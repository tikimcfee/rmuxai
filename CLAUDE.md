# CLAUDE.md

This is the manual for coordinating AI agents with the `agent` tool. Claude
loads it into every session started in this repo. It teaches the model and
the patterns; `agent help <command>` has every flag and is kept current, so
check it before relying on a detail here.

## The Golden Rule

**The `agent` binary is your interface to other agents.** Spawning,
messaging, waiting, reading results, and answering prompts all go through
it. Don't drive `g3d` yourself, and don't pass messages through files in
`/tmp`.

If `agent` can't do what you need, confuses you, or gives an error that
doesn't say what to do, don't hack around it. File it, then carry on:

```bash
agent friction list                                  # already filed? then:
agent friction +1 12 "hit it again with --next"
agent friction add "logs can't show just one turn" --kind missing
```

People working on the tool fix what's filed and resolve the entries.
`--kind` takes `help`, `error`, `missing`, `bug`, `docs`, `brief` (a brief was
unclear), `handover` (a handover lost something), `skill` (the skill or
briefing misled), or `other` (the default).

Each host has its own friction box. When an entry is the same problem as
one filed on another host, link them; both stay open and count their own
votes, `show` and `list` name the other, and resolving either resolves both
over the bus:

```bash
agent friction link 4 34@workstation    # this host's #4 is workstation's #34
agent friction show 4                 # lists #34@workstation, its status and votes there
agent friction resolve 4 --note "status reads the trust prompt (abc1234)"
                                      # resolves #34@workstation too (--only: just #4)
agent friction links --dangling       # links gone stale, with what to run
```

A link goes stale when one end is closed and the other isn't (`out of
step`), the other host has no link back (`one-sided`), has no such entry
or a different one under that id (`not found`), or doesn't answer
(`unreachable`, with what was last seen). `show` and `list` flag it with `!`,
and `show` and `links` say what to run. If a host is unreachable when you
link or resolve, it's done here and the command prints what's left; once
that host answers, `agent friction resolve 4 --linked` passes #4's
resolution on. `unlink` removes a link on both hosts.

## Start Here

```bash
agent                    # who you are, this host, your agents, the bus, what to run first
agent help               # every command, grouped by task
agent help wait          # one command's details and examples
```

If `agent` isn't on your PATH, run it by full path. A spawned agent's
briefing gives that path. In this repo, `make build` builds `bin/agent` and
`bin/agent-busd`, the bus server.

Results go to stdout; at most one hint about what to do next goes to stderr
(`-q` drops it). Exit codes: `0` done, `1` failed, `2` `wait` timed out, `3`
`friction add` found a similar entry and didn't file (`agent run` exits with
its script's exit code). Errors say what failed and what to try. Most read
commands take `--json`.

## How It Works

- Each agent is an AI CLI (`claude`, `aider`, `agy`, or a custom backend)
  running in its own `g3d-termd` session (namespace `agents` by default).
  Agent `helper` runs in session `agent-helper`. Agent commands take the
  agent name; the low-level `session`, `keys`, and `key` take the session
  name.
- It's recursive. A spawned agent has the same `agent` binary, so it can
  message others and spawn its own helpers. When an agent spawns one, the
  new agent is its helper: `agent list` nests it under its parent. Any
  agent or person may resume, revive or clean up any agent; by custom, an
  agent cleans up the helpers it spawned and leaves others' agents alone
  unless asked.
- An existing `g3d-termd` session can also be registered on the bus without
  restarting what's running in it: `agent adopt <name>` (or `--session <session>`).
  Cleaning up an adopted agent unregisters it and leaves its session running.
  rmuxai never launches anything in an adopted session, so `agent resume`
  refuses one: if its CLI exits, start it there yourself (`claude -c`
  continues its last conversation) and adopt keeps tracking it.
- A spawned agent has `AGENT_NAME` set, and its first message tells it its
  name, its host, who started it, and how to use `agent` (a briefing, saved
  as `.rmuxai/agents/<name>/instructions.md`).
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
  `trust: <folder>`), or another dialog Claude shows on its own, at startup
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
- Everything is per host and lives next to the binary, in `.rmuxai/`
  (`agent-busd`, the embedded Zenoh router that `agent bus run` starts, sits
  next to `agent`). Two copies of `agent` (e.g. `bin/agent` and an installed
  one) see separate agents. The agent bus links hosts; only reaching another
  host needs it.

### What a spawned Claude agent may run without asking

Spawn pre-allows these for the agent's session: `send`, `deliver`, `list`,
`status`, `statuses`, `wait`, `events`, `capture`, `logs`, `stage`, `sessions`,
`transcript`, `state get`, `state list`, `history`, `friction add`, `friction
+1`, `friction list`, `friction show`, `friction link`, `friction links`, `roster list`,
`roster show`, `roster pick`, `roster picks`, `roster note`, and the index's
reads: `index search`, `index show`, `index tree`, `index related`, `index
stale`, `index config`, `index usage`, `index misses`.

Everything else prompts the person, on purpose: `spawn`, `resume`, `revive`,
`template`, and `cleanup` start and stop agents; `run` runs a script; `approve`,
`deny`, `keys`, and `send --force` would let one agent answer another's
prompts; `state set` isn't on the list either, nor are `friction accept`,
`resolve` and `unlink` (which erases a link on both hosts).

Two things allow them. Spawn adds rules for `agent <cmd>` and the
binary's full path, and rmuxai's own PreToolUse hook approves the same
commands however the binary is reached: `./bin/agent status`, another
relative path, a symlink, or `agent -q list`. The hook approves only one
plain run of this binary with a safe subcommand (one trailing `;` and a
`\` + newline line continuation between words, after a space or tab, are
accepted). Only `-q`/`--quiet` may come before the subcommand, and root flags
(`--backend`, `--backend-config`, `--termd-ns`) are refused after the
subcommand too. A chain (`;`, `&&`, `||`, `&`, a pipe), a variable or
`$(...)`, an `env` or `A=1` prefix, a glob or brace, an unquoted `~` or `#`
comment, a bare name resolved through a relative or `~` `PATH` entry, control
characters other than newline and tab inside quotes, or any redirection other
than `>/dev/null`, `2>/dev/null`, `&>/dev/null`, `>>/dev/null`,
`2>>/dev/null`, `2>&1`, and `>&2` (`&>>` is refused) gets the normal prompt,
and so does `$A send ...`: the hook can't see the shell's variables, so run
the binary by name or path. The hook never denies anything, and a settings
`deny` rule still wins over it.

## The Core Loop

### 1. Spawn

```bash
agent list                                          # reuse an agent before spawning another
agent roster pick --task review                     # which harness, model and host suit it (below)
agent spawn helper --backend agy --model MODEL      # no first message
agent spawn helper --pick review tasks/review.md    # the roster chooses backend, model, effort, host
agent spawn helper --backend claude tasks/build.md  # first message: read and execute that file
agent spawn helper --backend claude --handoff docs/lanes/helper.md tasks/build.md
agent spawn helper --backend claude --brief review  # first message: a stored brief's content
agent spawn helper --backend claude --task-id hub-t1 # link to a fleet task, register artifacts, inject assigned work
```

Spawn sends the task file or `--brief` as the first message (the old `--task` flag remains a hidden alias for `--brief` on spawn for one release — distinct from `--task-id`, which links the agent to a fleet work item from `agent task`, registers the agent plus any secondary checkout directory and non-default line on success, and injects a compact data-framed `## Assigned work` block into its briefing; a failed spawn registers nothing, only a positive task-not-found fails `--task-id`, and an unreachable store adds a one-line note only when `--task-id` was passed). Without either,
send the first message yourself. It returns once the CLI has started and
says what status it found: "idle" means ready for a message. In a folder
the CLI hasn't trusted, it says the agent is waiting at its workspace trust
prompt: `agent approve <name>` trusts the folder (a Claude agent's first
message waits for that, then goes in), or respawn with `--trust-workspace`,
which answers it at launch (trusting a folder enables its own hooks and
settings, so only for folders you trust). A Claude agent is launched
with `--settings '{"skillOverrides":{"auto-mode-setup":"off"}}'` (its
session only): that turns off `/auto-mode-setup` there, and with it the
"Teach auto mode about your environment?" offer, which comes up when a
turn ends and would take the next message's keys. The agent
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

### 2. Send

```bash
agent send helper "review internal/auth for injection bugs"
```

`send` says what it did and the status it saw. An agent at its prompt gets
the message typed into its terminal: `Sent to helper (it was idle).` "Sent"
means typed, not read.

A Claude or agy agent that is busy (`processing`, or `waiting` on a prompt)
holds the message instead: `Held for helper until its turn ends (it was
processing).` A hook hands over every held message at once, oldest first:

- Claude, when the turn ends: its Stop hook's output, and Claude goes on with
  them as its next step; its screen shows them as `Stop hook feedback: A
  message arrived while you were working: ...`.
- agy, when its current step ends (`Held for helper until its current step
  ends`): its PostInvocation hook, which fires after each model call and its
  tools, mid-turn or last. Each message shows in the pane as a `> [from ...]`
  prompt of its own, and the model answers them in the same turn. One over
  64 KB goes in labeled parts, since agy silently cuts longer ones.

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
agent record, so the recipient answers in its reply. In a message from
another host, the tag's host is verified by the bus (the receiving host
puts in the host the call came from, whatever the sender wrote), and the
name is the sender's claim. A message from a host whose `agent` predates
that is marked `[from name@host] (host not verified) ...`. A slash command
(`/compact`, `/model claude-fable-5-1`) is left unmarked whoever sends it,
so the CLI runs it (`agent history` still records who sent it). A message
starting with a path (`/tmp/out.txt is ready`) isn't a command. Claude's
`/model` also saves the model as the default for every new session in the
user's settings: to run one helper on another model, `spawn --model`.

Claude takes a typed message over 800 characters, or with 3 or more line
breaks, as a paste, and shows the model pasted text as material rather than
as the request. So `send` types such a message to a Claude agent whose hook
reaches it as one short line (its first line and `[rmuxai message #N,
...]`), and the hook that prompt runs (`UserPromptSubmit`) hands the model
the whole message with it: up to 10,000 characters inline, beyond that as a
file Claude saves, with a preview. It works mid-turn (`--now`), over the
bus, and for spawn's first message; `wait --next` and `_result` cover the
reply as usual. agy takes long typed messages as the request, unchanged.

`agent queue helper "..."` delivers a message when the agent is idle. For a
Claude or agy agent it does what `send` does. For other backends it needs `agent
watch` running on this host, and says so when no watcher is running. It's
local only; use `send` for other hosts, which hold or type a message the
same way.

### 3. Wait

```bash
agent send helper "run the tests" && agent wait helper --for idle,waiting --next --timeout 30m
```

- `--next` is required right after a send: until the agent picks the
  message up, it still looks idle from its last turn, so plain `--for idle`
  returns at once. `--next` waits for the turn the last send started, and
  counts it even if it ended before `wait` began (`send` records when it
  sent). So a second `wait --next` with no new send returns that same turn
  at once.
- Include `waiting`. A helper blocked on a permission prompt stays
  `waiting` until someone answers. Without it in `--for`, `wait` says once
  on stderr that it saw `waiting`, and keeps waiting.
- `wait` prints the status it reached. Exit `2` is a timeout; exit `1` is
  an error, including the agent exiting.
- Name several agents to wait on them all at once (see Fan out, below).

### Who needs a person?

```bash
agent wait --any --for waiting          # blocks until any agent here is at a prompt
agent wait --follow --for waiting       # a line per new prompt, until Ctrl-C
```

With no names, `wait` watches every agent on this host except you. It
prints which agent and what it's asking, e.g. `helper: waiting (permission:
Bash: rm -rf build)`. Run it again once you've answered: an agent still at
its prompt is reported again at once. `--follow` reports each prompt once,
and picks up agents spawned while it runs: leave it in a spare terminal, or
read its lines from a script.

### 4. Read the result

```bash
agent state get helper _result     # a Claude or agy agent's final reply for its last turn
agent logs helper                  # what it did: prompts, tool calls, replies
agent logs 3f3a9c --talk           # any session, by id or path: prompts, replies, one-line calls
agent logs 3f3a9c --grep "cargo test" --lines 20   # a long one in parts (--start N pages)
agent logs helper@hub --talk       # another host's agent, the same way
agent capture helper --lines 100   # its screen now: a dialog, a stuck turn
```

Read an agent through its records first: `_result`, `logs` (the CLI's
transcript, whole and structured) and `state`. The screen is a view, not the
channel: use `capture` for what only the screen shows (a dialog, a covered
input line, what a person watching sees), not to read replies.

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
taking over its terminal, use `capture`.

### Live screen, for a terminal view

```bash
agent screen helper --socket ~/.local/run/screens/helper.sock      # this host's agent
agent screen helper@hub --socket ~/.local/run/screens/hub.sock     # another host's, over the bus
agent screen helper@hub --socket ~/.local/run/screens/hub.sock --read-only   # views may only watch
```

`screen` serves an agent's terminal, live, on a Unix socket that speaks
g3d-termd's own protocol, for a program with a VT emulator (the phone's
TermdView) to connect to as if it were termd: it says HELLO and subscribes,
then gets termd's frames, a repaint and then the program's output and
events, as termd sent them. Nothing is written to your terminal (that's
`attach`, over ssh). For another host's agent, that host's bus relays one
termd subscription per viewer (op `screen`) and reads it only while this
side pulls, so a viewer that falls behind leaves the bytes in termd's queue,
and termd catches it up itself (a `lagged` event and a fresh repaint).

A view that subscribes as `attach` types into the agent's terminal, as the
phone's terminal types into a local one: its typed bytes (`INPUT`) and its
`key` and `paste` requests (termd encodes keys for the program's modes) go
there in the order sent, through an input session of the view's own (op
`input` on the agent's host: a termd subscription that only types). One
batch goes at a time; what is typed meanwhile goes in the next, and a batch
the bus loses is sent again under its `seq`, which the host applies once.
Each key and paste is answered with what termd made of it; the first item
termd refuses ends its batch. A batch that fails, or may have been typed
(the bus never answered: it is never sent again), drops what was queued
behind it (`not_sent`), so the rest of a command isn't typed after a gap;
past 1 MiB queued, more is refused (`input_full`). A view's `take` (or a
subscribe as `own`) makes it the terminal's owner, so its `resize` sets the
size; a take is refused while someone else owns the terminal, unless
`--force-take`, and the size from before comes back when the view closes, or
after 15 minutes with nothing typed, taken or resized (the view gets a
`role` event, `attach`). If `agent screen` goes away, another host puts the
size back 60s later; for an agent on this host only an `agent screen` that
exits does (one killed outright leaves the size). Nothing is resized unless
a view asks. With `--read-only`, or a host
whose `--remote-ops` leaves `input` out (`screen` says so at start), the
view's keys are refused and its typed input dropped, and a `watch`
subscription is always read-only. Permission prompts are still answered
with `agent approve` and `agent deny`, and a message is still `agent send`:
the view is a keyboard. Each input session's open and close is in the
agent's host's command log (`agent history`), never what it typed. The
socket's directory must be yours and mode 0700, only your own processes may
connect (at most 32 views), and the socket is removed when the command ends
(Ctrl-C, SIGTERM, or its terminal closing). When the bus or the other host's
relay fails mid-stream, the view gets termd's `restart` error and subscribes
again; a host serves at most 16 streams (busy or full is `unavailable`: the
view tries again), and one nobody pulls for 60s closes; likewise 16 input
sessions. `screen` and `input` calls each have an in-flight budget of their
own on the bus, so watching never holds up typing, and neither starves other
ops.

### 5. Answer permission prompts

```bash
agent status helper -v                  # detail: the full pending tool call
agent approve helper --expect Bash      # yes, once, only if it's still that prompt
agent approve helper --always           # yes, and don't ask again
agent deny helper                       # no; for Claude this cancels the turn
agent send helper "do it without rm"    # after a deny, redirect it
agent approve helper --expect trust     # trust the folder at its workspace trust prompt
```

Read the detail before approving. `approve` and `deny` refuse unless the
agent is `waiting`, and refuse questions for the user (Claude's
`AskUserQuestion`, agy's `ask_question`, whose detail starts `question:`):
look with `capture` and answer in its session (`agent key agent-helper 2`
picks agy's option 2; `agent keys` types text). A `send` to a waiting agent
is held, never typed into the dialog. `--expect` guards against a
different prompt having replaced the one you read. These commands prompt the
person when an agent runs them.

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

Claude can queue several prompts (parallel tool calls, or a subagent's, which
can still be asking after the main turn ends). `status -v` describes the one
on screen and says how many more are queued (`permission: Read: /etc/hosts;
2 more queued`, `... (from the general-purpose agent)`); answer them one at a
time. Denying a main-agent prompt cancels the rest of its batch and the
turn; denying a subagent's ends only that call.

### 6. Clean up

```bash
agent cleanup helper
agent cleanup lead-build lead-build-test   # a helper's helpers are named along with it
agent cleanup --ended --dry-run            # every ended agent here, and why; changes nothing
agent cleanup --ended
```

Cleanup asks each idle agent to exit, kills its session, and deletes its
record, queued messages, state, and files. Its logs stay. It also marks any
matching task `agent` artifact cleaned in one best-effort store call (never
failing if the store is down). Read what you need
from state first. It prints one line per name and exits 1 if any wasn't
cleaned up. Any caller may clean up any agent, with one refusal: an agent
can't clean up itself, since that kills the session running the command.
Given names, it never removes an agent you didn't name: helpers you leave
out stay, and it says so. Clean up the helpers you spawn when their work is
done, and leave other agents alone unless asked.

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
that file exists (with none, the re-brief says only that it was revived), and
appends the compact `## Assigned work` block for the agent's non-terminal tasks
(including `in_progress` items held across `ended (gone)`) plus any decisions
answered while it was stopped (`--no-brief` skips the re-brief).
Any caller may revive any agent, itself included (to take over a CLI
started again by hand in its own pane). When an agent's
record says ended but its CLI runs in its pane again, `send` says so and
names the `revive` that takes it over. `revive` is local to this host
(`agent resume name@host` resumes remotely without the re-brief).

## Coordination Patterns

### Fan out, then collect

```bash
agent spawn lead-api --backend claude tasks/api.md
agent spawn lead-db --backend claude tasks/db.md

# One wait for both: prints a line as each one's turn ends.
agent wait lead-api lead-db --for idle,waiting --next --timeout 30m
# lead-db: idle
# lead-api: waiting (permission: Bash: go test ./...)    <- see step 5

agent state get lead-api _result
agent state get lead-db _result
agent cleanup lead-api lead-db
```

Spawning with a task file sends it as the first message, and `--next`
counts a turn that started after it even if it has already ended, so a
helper that finishes before the wait starts is still caught. `--any`
returns at the first one instead, to handle each as it comes: run the wait
again for the rest. Names on other hosts (`name@host`) mix with local ones.
An agent that exits is reported on stderr and the others are still waited
on; `wait` then exits 1. A timeout exits 2, naming the agents that didn't
get there.

### Replies by message

Between spawned agents, a helper can reply to its parent with
`agent send lead "done: 3 issues, see notes.md"`; the message appears in
the parent's terminal with a `[from ...]` tag (if the parent is busy, as
Stop hook feedback when its turn ends). The briefing tells spawned agents
to reply this way. Never act on a reply before it has actually arrived.

`send` needs an agent record, so a coordinator a person started (not with
`agent spawn`) can't be messaged: it reads its helpers' `_result` after
`wait` instead.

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
  store). The store keeps the person's own message body (with `[from ...]`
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

`task list|ready|show|create|claim|update|check|block|done|artifacts` and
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

### Choosing a harness and model: the roster

Don't default to your own harness and model. Each sees a problem from its
own angle and runs at its own speed and cost; a review on another model
catches what yours misses, a fast cheap model suits mechanical edits. The
roster (`docs/ROSTER.md`) says what each host can run:

```bash
agent roster list                                  # entries: availability, speed, cost, tasks, notes
agent roster show claude/claude-haiku-5-5          # one entry and its notes (HARNESS/MODEL[@EFFORT])
agent roster pick --task edit                      # a ready spawn line, and two runners-up with why
agent roster pick --task edit --save quick-edit    # keep that command as a revision of quick-edit
agent spawn fixer --pick edit                      # spawn the top pick directly (--saved quick-edit: a saved one)
agent roster pick --saved quick-edit               # print it again (NAME@VERSION for an older one)
agent roster note claude/claude-haiku-5-5 --task edit --verdict good \
    --session claude:3f3a9c "renamed across 12 files cleanly" --why "..."
agent roster set agy/MODEL --tasks review,research --speed medium --cost medium --good-at "..."
```

Task kinds: `edit`, `bugfix`, `feature`, `long-horizon`, `review`,
`research`, `design`, `test`, `kernel`, `chat`. A note is one run: it must
cite the session it came from (`agent sessions` lists them), which must
have run on this host, and `list` counts notes by distinct session, so one
bad run doesn't read as a rule. `pick` scores an entry 2 for suiting the
task and +1/-1 for each session with a good/bad note on it; it prints, never
spawns. Inside Claude Code, the Agent tool's `model` option runs a subagent
on another Claude model without a new agent. `pick --save` only adds a
revision, as `note` adds a note, so it goes with `pick`; `set`, `enable`,
`disable` and `remove` prompt the person.

### Heavy jobs: `agent run`

```bash
agent run build.sh                        # run in a memory-limited scope, wait, exit with its code
agent run build.sh --release -j 4         # everything after the script goes to the script
agent run --memory-max 24G --memory-high 20G build.sh
agent run --list --all                    # running jobs (--all: finished ones too)
agent run --show 17                       # job record, limits, exit code, and the exact script run
agent run --promote build.sh --as nightly # copy to .rmuxai/scripts/nightly (sha256 checked)
agent run nightly
```

Use `agent run` for builds, full test suites, benchmarks, and anything
memory-hungry so an OOM kills the job instead of the `g3d-termd` terminal
hosting your agent. Write a script file on disk (not `/tmp`) and pass it to
`agent run`: before starting, it records the script's content, sha256, who
started it, cwd, limits, and start time in `jobs`, then waits and exits with
the script's exit code.

On Linux it runs in `agent-job-<id>.scope` (`MemoryHigh` 75% and `MemoryMax`
85% of RAM by default, `MemorySwapMax=0` so swap or zram doesn't keep a
runaway build alive) and asks systemd to spare `g3d-termd` units first. Jobs
are non-interactive (null stdin) and get `CARGO_BUILD_JOBS=12` unless already
set; `TMPDIR` is inherited as set (or left at the OS default, e.g. `/tmp` on
Linux), while big or reused build directories (`CARGO_TARGET_DIR`) stay on disk
(`/var/tmp`). Jobs run in
parallel with no lock. On macOS (or if `systemd-run` can't start a user scope)
the script runs without memory limits, and its record says so.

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
their repo's last commit, and open friction. A peer that doesn't answer `fleet`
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
`tasks`/`decisions` must include the task store host in `--hosts`) it prints
every kind, each `--json` line with a `kind`: `status`; `agent` (spawned,
removed); `session` (a Claude session's SessionStart, UserPromptSubmit,
Stop, SessionEnd or Notification; a session no agent owns only while this
host's bus serves `manage` to its peers); `changed` (`friction`, `roster`,
`history`, `tasks`, or `decisions`); `message` (a message step recorded on
its destination host, in `agent export`'s `MessageLine` shape); `alive` (a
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

### Export, for displays and scripts

```bash
agent export                          # the tree for a person: stores, agents, transcripts
agent export --json --follow          # a snapshot, then one JSON line per change, until Ctrl-C
agent export --json --follow --since 1234   # resume after event 1234
agent export --json --all             # include departed (cleaned up) agents
```

Export reads only, runs no backend CLI, and logs one command-log row per
run, so many followers are cheap. Its status is the last hook report, not
the resolved status `agent status` shows. It also reads the stores of other
`agent` binaries that the `g3d-termd` `agent-*` sessions point at (a worktree's
`./bin/agent`), read-only. To coordinate, use `wait` and `_result`; export
is for programs that draw or log the tree. `docs/ARCHITECTURE.md` ("Export")
has the JSON shapes. Each agent carries `model` (its spawn/resume `--model`
when set, else the model its current transcript last used; omitted when
unknown). A departed agent's `session_id` is the one its
transcript's path names. `resumable` says whether `agent resume` would
continue an agent (claude or agy, not adopted, with a session, ended);
with `--hosts`, the other host works it out, and the field is absent
(unknown) from a host on an older `agent`. Messages are `message` lines
(held, typed, delivered, unsent; slash commands left out), each recorded
by the host whose agent got it and keyed by `msg` (`host:n`) across its
steps; the snapshot's `messages` has each host's newest 50, and `--follow
--hosts` passes on the lines those hosts publish on the bus.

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
agent manage view --json              # the whole view (agent-manage's View): what the manager GUI draws
agent manage view --only agents       # only the listed slices (agents, sessions, friction, history, data, usage, tasks, decisions)
agent manage view --only agents --departed --hosts hub,laptop   # include departed agents; ask only those hosts
agent manage view --only agents --fresh   # bypass peers' 30s reply cache (used by event-triggered refreshes)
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
with 2s and for its newest 300 sessions. A peer reuses its answer to the same
ask for 30s (unless `--fresh` is passed, which event-triggered reads use to bypass
the cache and refresh it), until its bus serves an op that may change something (a send, a
spawn, a resume, ...), so a view refreshed after an action shows it. A host's LLM plan limits
(`llm_usage`: Claude's session and week limits used and when they reset, GLM,
Kimi Code, agy, OpenRouter) are llm-exp's own figures, read from the snapshot
its usage widget's CLI caches (`~/.cache/llm-exp/usage-snapshot.json`); `agent`
asks no provider, and a host without that file has none.

Nothing in it is a second record: the store keeps only which sessions a
person untracked and the token cache. `--departed` also appends departed
(cleaned up) agents to the `agents` slice (`live: false`, `ended_at` set,
`resumable: false`, reusing `agent-export`'s departed-agent builder; older
peers ignore it): at most one row per departed name (its newest ended run,
excluding names that are live again), capped at the newest 200 by `ended_at`
with `departed_omitted` counting any left out. Unlike `agent export --all`,
which lists every ended run (multiple rows when a name was reused), `manage
view` keys by `name@host`; legacy rows from pre-runs stores have an empty
`ended_at` and still `live: false`. `--hosts h1,h2` asks only those hosts
(this host only if named; fleet tasks/decisions stay included as before). `untrack` makes `manage view` leave a
session out (`--untracked` shows them); the transcript stays, the harness can
still resume it, and `agent sessions` still lists it. It never takes a running
session unless named with `--force`. `agent cleanup` is what removes an ended
agent's record. `prune` deletes old records of finished things (history,
agent events, departed agents' runs, ended sessions' reports, delivered
messages, finished jobs; with `--logs`, departed agents' logs), backing the
database up first, and never recorded agents, state, held messages, friction
or transcripts. These commands prompt the person when an agent runs them.

The manager GUI is `agent-manager` (`manager/`, Makepad), installed beside
`agent`, sharing its UI-free model crate (`crates/agent-manager-core`): it
draws `agent manage view --json` (and `--only <slices>` on incremental bus
updates, fetching fleet-level `tasks` and `decisions` through the `tasks` op
routing and selectively refreshing individual items via `agent task/decide
show --json -- <id>` on `Changed` events) and runs `agent` commands for its
buttons (staging `agent decide answer` in a clean display terminal via `agent
stage` without pressing Enter so the person confirms on the CLI's person path,
never `ui_direct`), so it holds no state of its own.

```bash
agent transcript helper               # one session's events as JSON lines: a session line, then events
agent transcript 3f3a9c --follow      # by session id (or its start), live until Ctrl-C
agent transcript helper --from 18342  # resume after the line at that byte: the "at" of your last event
```

`transcript` is the stream a display or script reads, in the framing
`docs/EVENTS.md` describes: each prompt, thinking block, reply and tool
call whole, a tool's result as an update of its call. It takes an agent's
name, a session id or a transcript's path. `--follow` polls every 250ms,
and for a Claude agent sends its closing reply from the Stop hook before
the transcript holds it (a provisional say, updated when the copy lands).
`--until <byte>` ends a window; `--requests` adds what each model call was
sent. `agent logs` is the same events for a person.

## Other Hosts

Each machine has a host name on the bus: `AGENT_HOST` if set, else the
name its bus identity has (`agent bus rename` changes it; a former name in
`AGENT_HOST` means the current one), else the machine's name (on macOS
its LocalHostName, which the network doesn't change; elsewhere the short
hostname). Address an agent on another
host as `name@host`:

```bash
agent list --host hub
agent status helper@hub -v
agent send helper@hub "run the tests"
agent wait helper@hub --for idle,waiting --next --timeout 30m
agent capture helper@hub --lines 100
agent screen helper@hub --socket ~/.local/run/screens/hub.sock
agent approve helper@hub --expect Bash
agent spawn helper@hub --backend claude --cwd /srv/project tasks/build.md
```

`agent index search` works on every host: a host with no index of its own
asks, over the bus, every host whose index answers (`--host H` asks one).
Each answer says which host's index it came from, what that index holds of
each project (branch, commit, when it last read it), and whether each file
here matches the one indexed (`same here`, `differs here`, `not on this
host`). The answering host logs what found nothing; `agent index misses`
lists it there.

`status`, `capture`, `screen`, `logs`, `state get`, `state list`, `send`,
`deliver`, `wait`, `events`, `approve`, `deny`, `keys`, `spawn`, `resume`
and `attach` take `name@host` (`spawn` also takes `--host hub`). Host names
match ignoring case for this host and the peers it trusts (a hub trusts
every peer): `@mac-studio` reaches `Mac-Studio`. A host known only through the
hub is reached by its exact name; a "no bus answering" error names the
hosts this one knows. Not across hosts: `state set` and `state clear` (they
change this host's state only: have the agent set it, or run them on that
host), `queue` (use `send`), `revive` (use `resume
name@host`, or run `revive` on that host), `cleanup` (clean up on that host).
The other host's bus serves only its `--remote-ops`, which by default is
every op (`keys`, `input`, `spawn` and `resume` included): with those, a
linked host can type into terminals and start processes there as its user. A host
narrows the list with `agent bus restart --remote-ops <list>`, and refuses
the ops it leaves out. A list saved by an earlier `agent` (`bus/settings.json`)
stays as saved, so such a host serves the old default until its bus restarts
with the whole list. "no bus answering for host X" means that host's bus is
down, not linked, or doesn't serve that op.

`agent keys --terminal T [--ns NS] [--host H] "text" [--no-enter] [--json]`
types into any `g3d-termd` terminal by its id, an agent's or not, on this
host or (`--host`) another: in namespace `NS` (default: the one that host
runs its agents in; `wall` and `default` go too). It attaches as a writer
(termd's `attach` role, never `own`) and presses Enter after the text
unless `--no-enter`. It prints that it typed, or says why not and exits 1;
`--json` prints `{"typed":true}` or `{"typed":false,"reason":...,"error":...}`,
the reason being `no_terminal`, `input_full` (the program hasn't read its
earlier input and termd's buffer is full), `unanswered` (no bus answered:
the host is down, not linked, or doesn't serve `keys`), or `error`. To
another host it rides the `keys` op, which a host serves unless its
`--remote-ops` leaves it out; serving it lets every linked host type into
any terminal there, a person's own shells included. `keys` stays off the
pre-allowed list, on purpose.

A remote spawn's `--cwd` and task file are paths on that host (`--cwd`
absolute; without it, the agent starts in that user's home directory);
`--brief` is read from your own store and its content sent. `--resume`,
`--attach`, `--backend-config`, `--skip-permissions`, and
`--trust-workspace` are refused: run spawn on that host for those. A host
that serves `spawn` lets every linked host run commands there as its user
(spawn an agent, then approve its prompts). Spawned by agent `lead` on `laptop`, its
parent there is `lead@laptop`, and it replies with `agent send
lead@laptop`; spawned by a person, it has no parent. Spawn prints the agent as
`name@host` with its status, so `agent wait helper@hub` follows it.

```bash
agent logs helper@hub --lines 20     # what logs prints there, same flags
agent resume helper@hub              # that host's own resume, over its resume op
```

`logs name@host` returns what `agent logs --scrub` prints on that host,
redacted there before it leaves (secrets replaced in place, pasted blocks
labelled as data; with `--terminal`, the terminal log's lines with their
secrets replaced), cut to fit a bus message (512 KB; the newest events are
kept, and stderr says how much was left out). A host whose agent predates
that sends its logs unredacted, which `--scrub` (and a dream's agent)
refuses. `resume name@host` runs that host's resume, so its
refusals are that host's (not claude or agy, no session, not ended,
adopted); like `spawn`, it starts a process as that host's user, and like a
remote spawn it refuses `--skip-permissions` and `--trust-workspace` (run
resume on that host for those).

### Starting agents across hosts with templates

```bash
# on hub (local only: edits .rmuxai/templates.json):
agent template add builder --backend claude --cwd /srv/project --brief docs/lanes/builder.md --model claude-opus-5-5
agent template remove builder

# from any linked host (served by default in --remote-ops; omit --host for this host):
agent template list --host hub
agent template start builder --host hub     # spawns builder@hub from hub's template
agent template resume builder --host hub    # resumes builder@hub if it has ended
```

Templates let peers start or resume pre-approved agents on another host,
including one whose `--remote-ops` leaves open `spawn` and `resume` out. `template add`
requires `--backend` (`claude`, `agy`, `aider`, or `shell`) and `--cwd`
(optional `--brief`, relative to `--cwd` or this directory, `--model` and
`--effort`). A
`start` or `resume` request carries only the template's name and who asks: no
command, `cwd`, model, or brief crosses the bus. The receiving host reads its
own `.rmuxai/templates.json` and spawns the agent named after the template:
started by an agent, `spawned_by` is that agent (`name@host` across the bus) so
replies go back; started by a person, it has no parent. `start` refuses when
the template's agent already exists (running, or ended and not cleaned up);
`template resume` brings back an ended template agent regardless of which host
or caller started it. A host with no `templates.json` starts nothing; `add` and
`remove` are local only (`remove` leaves any running agent of that name
untouched).

```bash
agent attach helper@hub              # ssh -t hub '<hub's agent binary>' attach 'helper'
agent resume helper@hub --attach     # ssh -t hub '<...>' resume 'helper' --attach
agent bus ssh hub me@hub.lan         # where ssh goes for hub (default: the host's name)
```

The bus can't carry a terminal, so `attach name@host` and `resume
name@host --attach` run ssh: to the host's destination (`agent bus ssh
<host> <dest>` sets one, `agent bus status` shows them; `~/.ssh/config`
still applies), running the agent binary that host names in its `list`
reply (an absolute path of plain characters, quoted). `agent` becomes ssh
(exec, so a signal to it reaches ssh and nothing is orphaned), and so
needs a terminal. ssh is a separate trust path from the bus: your ssh
keys, not the bus's pinned ones. Attaching to another host needs `ssh
<dest>` to work from here; if ssh fails, its own error is what you see,
after a line saying it was ssh. Over ssh, `resume --attach` runs as you on
that host, as if typed there, not through its `resume` op.

### Setting up the bus

One `agent bus` per machine; one machine, the hub, accepts links from the
others. Pairing works like SSH keys: only public bundles are copied.

```bash
agent bus init --url tls://<hub-address>:7422   # on the hub
agent bus init                                  # on every other machine
# copy each machine's printed <host>.pub.json to the other side, then:
agent bus trust <other-host>.pub.json           # compare the printed key/pin with the other side's
agent bus start --listen 0.0.0.0:7422           # hub (Linux: allow 7422/tcp from the LAN)
agent bus start                                 # every other machine
agent bus status                                # running? which peers are linked?
```

The bus runs in `g3d-termd` session `rmux-bus`. `agent bus restart` restarts it
with the settings it runs with (`--listen`, `--remote-ops`); run it after
`trust`. The bus reads trust when it starts, so every trust change applies on
a restart. Give restart one of those flags
to change just that setting (`--remote-ops` takes the whole list). `start`
and `restart` save the settings (`bus/settings.json`), and a later `agent
bus start` without flags uses them, so after a reboot the hub listens and
peers may call the same ops as before.

To have the bus come back by itself after a reboot (Linux):

```bash
agent bus service install                    # a systemd user unit runs the bus from boot
agent bus service install --resume lead,lead-build   # and resumes those agents after it
agent bus service status                     # what is installed and whether it runs
agent bus service remove
```

`service install` writes `rmuxai-bus.service` (in `~/.config/systemd/user`),
which runs `agent bus run --saved`: the bus with its saved settings. With no
bus running it starts at once; a bus already running in session `rmux-bus`
is left alone, and `agent bus stop` then `agent bus start` hands it to the
unit (or the next boot does). While the unit runs the bus, `bus status`,
`start`, `stop`, `restart` and `rename` work as before, through systemctl
instead of the session, and the bus's output is in the journal (`journalctl
--user -u rmuxai-bus`). `--resume a,b` (or `--resume-all`, for `agent resume
--all`) also writes `rmuxai-resume.service`, which runs once per boot after
the bus and resumes those agents in that order; `--no-resume` removes it. The
units start at boot only with linger on (`loginctl enable-linger`); `service
status` says. `--dry-run` prints the units and commands and changes nothing.
These prompt the person when an agent runs them.

Dropping a peer, or renaming a host:

```bash
agent bus untrust old-laptop      # removes its bundle and ssh destination, restarts the bus
                                  # (--no-restart: later, with agent bus restart)
agent bus rename studio           # this host is now "studio": same keys, the certificate
                                  # signed again under the new name, bus restarted as studio
# copy the printed studio.pub.json to each peer, then on each:
agent bus trust studio.pub.json --renames Mac-Studio
```

Untrusting on one side cuts the link (untrust prints what the other side
runs to drop it too); untrusting the hub leaves this host reaching no
other host. A rename keeps the keys, so `trust --renames` checks the new
bundle has the old name's key and pin before replacing it, rewrites that
host's references to the old name (its agents' `spawned_by`, friction
links, the `bus ssh` destination), and restarts the bus. A plain `trust`
of a bundle with a trusted peer's keys is refused and points at
`--renames`. Until the hub has re-trusted a renamed leaf, the leaf links
but requests to `name@<new>` don't reach it. Former names stay aliases on
both sides (`bus/host.previous` here, the peer bundle's `aka` there):
`AGENT_HOST=<old>` in agents spawned before the rename means the new name,
and `name@<old>` (in held messages, briefings) reaches the host. Hosts
that only reach the renamed one through the hub keep their references to
the old name.

`agent bus reissue` signs this host a new certificate under the same
name and key (the pin stays), the way `init` makes one now, and writes its
bundle again. Each peer then runs `agent bus trust <host>.pub.json`, which
replaces the old bundle. A peer holding a certificate that names the host
differently (one from before rmuxai) refuses the new one until then.

Trust: links use TLS 1.3 with each side's certificate pinned, and each host
authenticates with its own key; no secrets are shared. The hub routes all
cross-machine traffic, so run it on the machine you trust most; a machine
links to one hub, so only one trusted bundle may carry a `url`. Every
call names its caller's host, and the access lists let a host call only as
itself, so the serving host knows which host asked: the host in `[from
name@host]`, `spawned_by`, a staged terminal's `RMUXAI_STAGED_BY`, the
command log's `input` rows and the index's query log is that verified
host (a host reached through the hub is as verified as the hub); the
agent name is what the caller says. A call from an `agent` that predates
this (or through a hub that does) is still served for one release, its
host taken as claimed and marked `(host not verified)` in a message's
tag, a staged terminal's provenance and those logs. Replies
aren't signed in v1. Status events are hints that `wait` confirms with a
real status check. Text from other hosts is stripped of terminal control
sequences; `capture --raw` and `--json` get the other host's cells and
draw them here, so no escape sequence from it is ever printed.

**macOS:** from inside a background `g3d-termd` daemon, the bus (`agent-busd`)
can't dial other machines on the LAN unless `agent-busd` holds its own Local
Network permission. The link fails with `no route to host` in
`.rmuxai/bus/bus.log`, with no alert. Build with `make macos` in a terminal
on the Mac, then `make install` (`make macos` embeds `Info.plist` into and
signs `bin/agent` with an Apple Development or Developer ID identity;
`CODESIGN_IDENTITY=...` picks one; it signs `bin/agent-busd` the same way).
Signing needs the login keychain, which
is unlocked only in the Mac's GUI login session. A `g3d-termd` terminal has
the session of whoever started the `g3d-termd` *daemon*, so over SSH,
`make macos` signs only in a `g3d-termd` daemon started from a terminal on
the Mac (or by a LaunchAgent in the GUI domain: `docs/ARCHITECTURE.md`,
"Signing over ssh"); one started over SSH can't (codesign:
`errSecInternalComponent`), and `make macos` then says so. `agent bus restart`
and `rename` keep the bus's session, so they don't stop the daemon. On the
first `agent bus start`, allow "rmuxai" to find devices on the local network.

## When Things Go Wrong

Start with `agent status <name> -v`, then `agent logs <name> --talk` for what
it did, and `agent capture <name>` for what its screen shows.

| Symptom | What to do |
|---------|------------|
| `waiting` | `status -v` shows the prompt; approve, deny, or ask the person. Tool `trust` is the CLI's workspace trust prompt: approve trusts the folder. Tool `dialog` is a dialog Claude showed on its own (an offer, a notice): `deny` closes it, and held messages go in. |
| `send` says a dialog took the message, or `Typed into X without checking ...: its input box never showed the message` | A dialog came up as it typed (or the screen isn't one agent reads): `status -v` and `capture` show it; `deny` closes a dialog, then send again. |
| `unknown` (non-hook backends) | `capture` to look; coordinate on state or messages instead. |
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
| `agent screen name@host` says "no bus answering ... does it allow \"screen\"" | The same for `screen`: on that host, after updating both binaries, `agent bus restart --remote-ops <its list>,screen`. |
| `agent screen name@host` says that host's bus "doesn't serve \"input\"": views are read-only | Its bus predates `input` or its `--remote-ops` leaves it out: on that host, after updating both binaries, `agent bus restart --remote-ops <its list>,input` (leave it out to keep views read-only). |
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
  interrupted only once its last hook is 3s old. `export` shows such a turn
  as `processing`, its last report.
- Claude's own dialogs (tool `dialog`) are read off its screen, by their
  footer of key hints (`Enter to confirm · Esc to cancel`) under a border.
  A dialog drawn without one reads as `idle` (send then says its input box
  never showed the message, rather than "Sent"), and `export` shows the
  last report. Only the auto-mode offer is prevented at spawn.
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
- Bus replies are unsigned (see trust, above).
- `export` shows the last reported status: an interrupted permission
  prompt stays `waiting`, and a crashed CLI keeps its last status, until
  the next hook. A store written by an `agent` built before export has no
  events: `--follow` re-reads it when it changes, so its spawns and
  cleanups arrive as a whole-store update, not as events.
- `export --hosts` lists other hosts through `list` only: no store or
  transcript for them, and `--follow` re-lists them every 30s (`agent fleet`
  queries full host snapshots). A host on an older `agent` sends no `model`,
  `detail`, `session_id`, `cwd`, `attached` or `resumable`: absent means unknown.

## Custom Backends

```json
{"name": "my-cli", "launch_command": "my-cli --some-flag", "init_message_format": "Please read %s",
 "idle_pattern": "^> $", "processing_pattern": "(Working|Thinking)"}
```

`agent spawn helper --backend-config my-cli.json`. `launch_command` is
required; `%s` in `init_message_format` is the task file. Status comes from
scraping with the two patterns.

## Data

Everything lives in `.rmuxai/` next to the binary (`agent-busd` sits next to
`agent`):

```
.rmuxai/
├── rmuxai.db        # agents, runs, agent events, messages, tasks, state, command log, friction, jobs, scripts, host_state
├── templates.json    # optional: agent templates peers may start or resume on this host
├── scripts/          # scripts saved by agent run --promote
├── logs/             # <name>.log (terminal) and <name>.transcripts; survive cleanup
├── agents/<name>/    # launch.sh, instructions.md (the briefing), deliver.log
│                     #   and deliver.lock (the held-message deliverer)
├── bus/              # this host's keys and certificate, peers/, bus.log, ssh.json,
│                     #   settings.json (how agent bus start runs it)
└── watch.lock        # held by each running watcher
```

State keys starting with `_` are written by status reports (`_status`,
`_detail`, `_tool`, `_tool_input`, `_result`, `_transcript`, `_turn_at`,
`_named`, ...) and by `send` (`_sent_at`, `_unsubmitted`, `_unchecked`).
Delete the folder to reset that binary's agents.

## Working on rmuxai

The repository is one Cargo workspace at its root (`crates/`, the binary is
`crates/agent` and the shared UI-free fleet model is `crates/agent-manager-core`),
with the manager GUI in `manager/` as a workspace of its own. The project was
called gomuxai until 2026-11; that repository is archived. Architecture, status
detection, fleet internals, the bus, and macOS signing are in
`docs/ARCHITECTURE.md` and `docs/FLEET.md`. Build and contributor checks are in
`docs/DEVELOPMENT.md`; user setup is in `README.md`.
