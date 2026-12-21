# AGENTS.md

This is the manual for coordinating AI agents with the `agent` tool. Agents
load it into every session started in this repo. It teaches the model and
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
agent friction +1 hub-t12 "hit it again with --next"
agent friction add "logs can't show just one turn" --kind missing
agent friction resolve hub-t12 --resolution "status reads the trust prompt (abc1234)"
```

Reports live in the hub task store as `kind = report` items (one fleet-wide
box reached over the bus from every host). People working on the tool fix
what's filed and close entries with `agent friction resolve` (or `--wontfix`
/ `--dup <id>`), or by linking a fixing task with `agent task create|update
--resolves <id>`. `--kind` takes `help`, `error`, `missing`, `bug`, `docs`,
`brief` (a brief was unclear), `handover` (a handover lost something),
`skill` (the skill or briefing misled), or `other` (the default). When the hub task store is unreachable, `friction
add` and `friction +1` (without `--if-version`) queue locally and deliver
automatically once the hub is back (`agent task outbox` shows what is
waiting).

## Start Here

```bash
agent                    # who you are, this host, your agents, the bus, what to run first
agent help               # every command, grouped by task
agent help wait          # one command's details and examples
```

If `agent` isn't on your PATH, run it by full path. A spawned agent's
briefing gives that path. In this repo, `make build` builds `bin/agent` and
`bin/agent-busd`, the bus server.

Release builds go through the `Makefile` (`make build`, `build-tools`, `macos`,
`arm64`), not a bare `cargo build --release`: `crates/xtask` remaps the home
directory, cargo's home and the checkout out of the binaries, reads each one
back, and copies none that still names them. This repository's own tooling is
Rust, in `xtask` and the tool crates: no shell scripts. A binary built around it carries
the build machine's paths (1143 in one `agent`, measured 2026-12-21).

Results go to stdout; at most one hint about what to do next goes to stderr
(`-q` drops it). Exit codes: `0` done, `1` failed, `2` `wait` timed out, `3`
`friction add` found a similar entry and didn't file (`agent run` exits with
its script's exit code). Errors say what failed and what to try. Most read
commands take `--json`.

## How It Works

- Each agent is an AI CLI (`claude`, `agy`, or a custom backend)
  running in its own `g3d-termd` session (namespace `agents` by default).
  Agent `helper` runs in session `agent-helper`. Agent commands take the
  agent name; the low-level `keys` command takes the session name (or `name@host`).
- It's recursive. A spawned agent has the same `agent` binary, so it can
  message others and spawn its own helpers. When an agent spawns one, the
  new agent is its helper: `agent fleet` nests it under its parent. Any
  agent or person may resume, restart, or clean up any agent; by custom, an
  agent cleans up the helpers it spawned and leaves others' agents alone
  unless asked.
- A spawned agent has `AGENT_NAME` set, and its first message tells it its
  name, its host, who started it, how to work here (what's cheap, what's
  gated), and how to use `agent` (a briefing, saved as
  `.rmuxai/agents/<name>/instructions.md`).
- Everything is per host and lives next to the binary, in `.rmuxai/`
  (`agent-busd`, the embedded Zenoh router that `agent bus run` starts, sits
  next to `agent`). Two copies of `agent` (e.g. `bin/agent` and an installed
  one) see separate agents. The agent bus links hosts; only reaching another
  host needs it.

For how each status is read (hooks, the workspace trust prompt, Claude's own
dialogs) and how dream/act confinement works, read `docs/CLI-REFERENCE.md`
("How it works, in detail").

## The Core Loop

### 1. Spawn

```bash
agent fleet                                         # reuse an agent before spawning another
agent roster pick --task review                     # which harness, model and host suit it (docs/ROSTER.md)
agent spawn helper --backend agy --model MODEL      # no first message
agent spawn helper --pick review tasks/review.md    # the roster chooses backend, model, effort, host
agent spawn helper --backend claude tasks/build.md  # first message: read and execute that file
agent spawn helper --backend claude --handoff docs/lanes/helper.md tasks/build.md
agent spawn helper --backend claude --task-id hub-t1 # link to a fleet task, register artifacts, inject assigned work
agent spawn helper --backend claude --role reviewer  # inject a role overlay from the active practice store
```

For what spawn does and its flags (the first message, the workspace trust
prompt, `--cwd`, `--model`, `--effort`, `--pick`, `--handoff`, `--task-id`,
`--role`, `--resume` and `--continue`), read `docs/CLI-REFERENCE.md` ("1. Spawn").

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

Every message carries a sender tag: `[from name@host]` from an agent (as the
processes show it), `[from a person on host]`, `[from a Claude session on
host]`, or `[from an agy session on host]` from someone with no agent record,
and `[from an unverified caller on host]` when the sending host couldn't tell
whether an agent sent it. Never relay that last one as a person's words.

A long message reaches a Claude agent as one short line, `[rmuxai message
#N, handover #M, ...]`, with its whole text handed over by hook: `#N` is the
message as sent (the number to cite as `HOST:N` in a task note or handoff);
`#M` is only the copy the hook handed over.

For the rest of send (held messages after Esc or a deny, `send --now`, how
typing into Claude is checked, sender tags, long messages), read
`docs/CLI-REFERENCE.md` ("2. Send").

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
agent logs helper --screen --lines 100   # its screen now: a dialog, a stuck turn
```

Read an agent through its records first: `_result`, `logs` (the CLI's
transcript, whole and structured) and `state`. The screen is a view, not the
channel: use `logs --screen` for what only the screen shows (a dialog, a
covered input line, what a person watching sees), not to read replies.

For what `_result`, `logs`, and `logs --screen` hold (an empty `_result` means
the turn isn't done), read `docs/CLI-REFERENCE.md` ("4. Read the result").

### 5. Answer prompts

```bash
agent status helper -v                          # detail: the full pending tool call
agent respond helper approve --expect Bash      # yes, once, only if it's still that prompt
agent respond helper always --expect Bash       # yes, and don't ask again
agent respond helper deny                       # no; for Claude this cancels the turn
agent send helper "do it without rm"            # after a deny, redirect it
agent respond helper approve --expect trust     # trust the folder at its workspace trust prompt
agent respond helper 2 --expect AskUserQuestion # answer an interactive question prompt
```

Read the detail before answering. `respond` refuses unless the agent is
`waiting` (`--force` overrides), and `--expect` guards against a different
prompt having replaced the one you read. Built-in replies (`approve`,
`always`, `deny`, `yes`/`y`, `no`/`n`) answer permission, workspace-trust,
and CLI dialog prompts; freeform replies are accepted at interactive
questions (`AskUserQuestion`, `ask_question`, whose detail starts `question:`,
where `yes`/`y`/`no`/`n` type literal text) and refused at binary
permission/trust/dialog prompts unless `--force` is given. Look at a complex
dialog with `agent logs helper --screen`, or press a single chord with
`agent keys agent-helper --key Escape` (remote: `agent keys helper@host --key Escape`). A
`send` to a waiting agent is held, never typed into the dialog.

For the workspace trust prompt, dialogs Claude shows on its own, and
several queued prompts, read `docs/CLI-REFERENCE.md` ("5. Answer prompts").

### 6. Clean up

```bash
agent cleanup helper
agent cleanup lead-build lead-build-test   # a helper's helpers are named along with it
agent cleanup --ended --dry-run            # every ended agent here, and why; changes nothing
agent cleanup --ended
agent cleanup helper@hub                   # another host's agent, by that host's own cleanup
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

For `cleanup --ended`, `resume` after a reboot, and turn-boundary `restart`,
read `docs/CLI-REFERENCE.md` ("6. Clean up").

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

For state, handoffs, heavy jobs (`agent run`), the fleet view and focus,
staging commands, events, and sessions, read
`docs/CLI-REFERENCE.md` ("Coordination patterns, continued"). For tasks and
reports (`agent task`, `agent friction`), read `docs/TASKS.md` ("Quick
reference"); for choosing a harness and model (`agent roster`),
`docs/ROSTER.md` ("Quick reference").

## When Things Go Wrong

Start with `agent status <name> -v`, then `agent logs <name> --talk` for what
it did, and `agent logs <name> --screen` for what its screen shows.

| Symptom | What to do |
|---------|------------|
| Every agent `unknown` (source `termd-dir`), and `send` says `no termd answers ... in G3D_TERMD_DIR=...` | `G3D_TERMD_DIR` is left set (a scratch probe's): `unset G3D_TERMD_DIR`. The agents didn't end. |

For the table of symptoms and what to do, read `docs/CLI-REFERENCE.md`
("When Things Go Wrong: the symptom table"); for known gaps, its "Warts".

## Where everything else is

This file is the core; the rest is opened when needed, and `agent help
<command>` has every flag:

- `docs/CLI-REFERENCE.md`: each core-loop step in detail, dream/act
  confinement, `resume` and turn-boundary `restart`, `agent practice`
  (central rules, skills, and roles), state, `agent run`, fleet and focus,
  `agent stage`, events, sessions, the symptom table, warts, custom backends,
  and the data directory.
- `docs/HOSTS.md`: other hosts (`NAME@HOST`, remote spawn, `agent keys
  --terminal`, `attach` over the bus), and setting up the bus.
- `docs/TASKS.md` ("Quick reference"): `agent task` and `agent friction`.
- `docs/ROSTER.md` ("Quick reference"): choosing a harness and model.

## Working on rmuxai

The repository is one Cargo workspace at its root (`crates/`, the binary is
`crates/agent` and the shared UI-free fleet model is `crates/agent-manager-core`).
The project was
called gomuxai until 2026-11; that repository is archived. Architecture, status
detection, fleet internals, the bus, and macOS signing are in
`docs/ARCHITECTURE.md` and `docs/FLEET.md`. Build and contributor checks are in
`docs/DEVELOPMENT.md`; user setup is in `README.md`.

### How work lands

Work lands in batches: a stage or feature is built on one integration branch and reviewed, checked, landed and installed once. While iterating, run `make lint` and `cargo test -p <crates you touched>`. A lane that adds or renames a command or flag also runs `cargo test -p agent --lib bus_events_test && cargo test -p agent --test help_fixtures` (the cross-command checks), even though it otherwise runs only its own tests. Don't run the full suite yourself before the recorded check; `rmuxai-check` is the one full run, after the batch review. A clean rebase needs no rerun.
