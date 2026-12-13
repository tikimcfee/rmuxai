# Fleet features

What the Rust `agent` adds to the Go tool, and how each piece decides. One rule runs
through all of it: **decide from state, never from log lines.** State means the store
(SQLite), the CLIs' own session registries and transcripts' metadata, systemd, git, and
replies from other hosts' buses.

Everything here is additive on the bus. A host whose bus doesn't serve one of the new
ops (left out of its `--remote-ops`) doesn't answer it, and the caller says so: there
is no falling back to `list`.

## Bus additions

| What | Subject | Payload |
|---|---|---|
| op `fleet` | `rmux/<host>/rpc/fleet` | `FleetRequest{report?: bool}` → `FleetHost` (below) |
| op `template` | `rmux/<host>/rpc/template` | `TemplateRequest{action: "list"\|"start"\|"resume", template, from}` → `TemplateResponse{templates?, agent?}` |
| focus events | `rmux/<host>/focus` | `FocusEvent{host, agent, session, at, by}` (agent `""`: nothing has focus) |

`fleet` and `template` join `AllOps` and `DefaultRemoteOps`. `fleet` only reads, like
`list`. `template` is safe to serve by default because a host with no templates file
starts nothing. The hub's peer permissions gain publish `rmux/*/focus` (every host's
but the peer's own denied, as for status events) and subscribe `rmux/*/focus`.

## `agent fleet`

One view across this host and every trusted peer, queried at once (3s each; with no bus
running here, this host only, noted on stderr).

```
agent fleet                # the tree, per host
agent fleet --json         # the same as one JSON document (FleetView), for displays and scripts
agent fleet --host hub     # one host
agent fleet --report       # the baseline numbers
```

`FleetView` is `{at, hosts: [FleetHost]}`. A `FleetHost`:

| Field | From |
|---|---|
| `host`, `bus_instance`, `host_ver`, `build`, `build_revision`, `local_changes`, `reachable`, `error` | the reply; `(bus_instance, host_ver)` is the serving bus's monotonic state version captured as a lower bound before reading SQLite (omitted when read locally without a bus; bus events are not stamped); `reachable: false` with `error` when the host didn't answer `fleet` |
| `agents[]` | the store's agents, as a tree by `spawned_by`: `name`, `session`, `namespace`, `spawned_by`, `backend`, `model` (its spawn/resume `--model` if set, else the model its current session's transcript last used), `effort`, `status`, `end_reason`, `detail`, `event`, `tool`, `tool_input` (redacted, ≤4 KiB while `waiting`), `since` (when the status began), `status_at`, `created_at`, `ended_at`, `held`, `oldest_held`, `session_id`, `session_name`, `transcript`, `harness`, `transcript_size`, `transcript_mtime`, `cwd`, `flags[]`, `children[]`, `live` (omitted when `true`), `attached`, `resumable`, `practice_ver`, `practice_stale`, `cli_version`, `cli_stale`, `adopted`, `restart_state`, `restart_gen`, `restart_error` |
| `departed_omitted` | count of departed agents left out when departed rows were requested and capped |
| `focus`, `client_focus[]` | the host's focus and display clients' focus records (below) |
| `jobs[]` | running `agent run` jobs: `id`, `script`, `by`, `started_at`, `unit`, `memory_max` |
| `handoffs[]` | handoff docs older than their repo's last commit (or unreadable, with `error`): `agent`, `path`, `doc_at`, `commit_at`, `error` |
| `friction`, `friction_rows[]` | summary `open`, `by_kind`, plus optional detailed `FrictionRow`s (`item_id` carries the hub report ID; projected from hub `kind = report` items on the task-store host, empty on leaves) |
| `outbox` | local task outbox counts (`{waiting, refused}`) when non-zero; omitted when empty |
| `practice_ver`, `practice_applied_ver`, `practice_drift` | active cached/published practice revision, last applied revision, and whether they differ |
| `messages[]` | the host's newest 50 `MessageLine`s |
| `report` | baseline metrics when requested with `--report` |
| `slices[]`, `sessions[]`, `sessions_omitted`, `usage_pending`, `history[]`, `data`, `llm_usage` | optional slice fields populated when requested (omitted when empty) |

Flags on an agent, each decided from the fields above:

- `stuck: waiting 14m` — status `waiting` for longer than 10 minutes.
- `stuck: 3 held, oldest 12m` — held messages older than 10 minutes, or 3 or more.
- `ended (quit), still recorded` — ended and not cleaned up.
- `name mismatch: session is "x"` — the CLI's session name or title isn't the agent's name.
- `restart failed (gen N): <error>` — the agent's last turn-boundary restart failed.
- `restart interrupted (gen N): <reason>` — a scheduled restart was interrupted (for example by bus shutdown).

The text view prints each host, its focus, the tree with flags, then jobs, stale
handoffs, friction counts, and any non-empty local task outbox (`outbox: <R>
refused, <W> waiting`), leaving out sections that are empty.

`--report` prints a baseline per host: agents by status and backend, sessions in the
last 7 days by harness, messages sent per day over 7 days, friction open and resolved
by kind, and long sessions (running over 3 days, with their compaction counts).

## Name at launch

The agent's name is the CLI's session name: `claude --name <agent>` at `spawn` and
`resume` (`adopt` launches nothing, so it leaves a Claude session's name as is), and for
`agy` (which has no launch flag for a title) `/rename <agent>` typed automatically at
the conversation's first clean idle `Stop` (when no messages are held, no dialog is up,
and the input line is empty; recorded in `_named` so each conversation is named once,
including adopted and resumed `agy` sessions). `fleet` reads the name back from the
session's own metadata and flags a mismatch; it never renames a running session.

## Templates: starting agents across hosts

`<data dir>/templates.json` lists what this host agrees to start:

```json
{"templates": [
  {"name": "builder", "backend": "claude", "model": "claude-opus-5-5",
   "cwd": "/srv/project", "brief": "docs/lanes/builder.md"}
]}
```

```
agent template list [--host hub] [--json]
agent template start builder [--host hub]    # spawn agent "builder" from its template
agent template resume builder [--host hub]   # resume it if it has ended
agent template add builder --backend claude --cwd DIR [--brief FILE] [--model M] [--effort E]   # local only
agent template remove builder                                                      # local only
```

`template add` takes `--backend` (`claude`, `agy`, `aider`, or `shell`) from the global
`--backend` flag and requires `--cwd` (an existing directory, stored absolute);
`--brief` (relative to `--cwd` or this directory, must exist), `--model` and
`--effort` (claude and agy only) are optional, and a duplicate template name is refused until removed.

A `start` or `resume` request carries a template's name and who asks, nothing else: no
command, `cwd`, brief, or model. The host reads its own file and runs its own spawn. The
agent is named after the template; when an agent starts it, `spawned_by` is that agent
(`name@host` across the bus, `name` on the same host) so replies go back, and when a
person starts it, the agent has no parent (`spawned_by: ""`). A `from` that names this
host (in any case, or under a name it had before `agent bus rename`) is refused across
the bus, since `name@host` would resolve it to one of this host's own agents. `start`
refuses when the template's agent already exists (running, or ended and not cleaned up).
`start` records on the agent it spawns the state key `template`, the template's name
(written by `start` only, never from a request; an agent's own key, like `handoff`, so
resumes keep it). `template resume` brings back an ended agent only when this host's
own records show it was started from that template (its `template` key is the
template's name): any linked
host may ask for that one, rather than only the agent that started it, but an agent of
the same name started any other way (`agent spawn`, in another directory) is refused,
so the op never resumes an arbitrary agent by name, even where the bus doesn't serve
`resume`. Editing the file is local only (`remove` leaves any running agent of that
name untouched); no bus op writes it.

## Focus and follow

```
agent focus [--host hub] [--json]            # which agent has focus
agent focus helper [--json]                  # set it here (local only; publishes a FocusEvent)
agent focus --clear [--json]                 # clear it here (local only)
agent focus --follow [--host hub] [--json]   # a line now, then one per change, until Ctrl-C
```

Focus is one value per host, kept in this host's store (`host_state`, key `focus`), and
set or cleared only on its own host. Setting or clearing it publishes on
`rmux/<host>/focus`; `fleet` carries it for anyone who asks later. `--follow` prints a
one-line notice on stderr (`-q` drops it), reads the current value (from this host's
store locally, or op `fleet` for `--host`), and streams changes over the bus; with no
bus running locally, `agent focus --follow` re-reads this host's store every second
instead. Cleaning up the focused agent clears focus and publishes the change.

## Client focus

```
agent focus --client wall helper[@hub] [--for-bot phone]                  # an agent, here or there
agent focus --client wall --terminal term-12 [--ns wall] [--target-host hub] [--for-bot phone]
agent focus --client wall --clear
agent focus --client wall [--host laptop] [--json]                         # read
agent focus --follow --client wall [--host laptop] --json                  # a line now, then each change
```

Apart from the host's one focus, each display client on a host (a wall, a deck: a name of
letters, digits, `_` and `-`) keeps a focus record of its own, for a bot to follow so it
knows where to type. A record is a hint and grants nothing: the bot checks the target exists
(`agent status NAME@HOST`, or the terminal on its host) before typing.

The record, one JSON object (`--json`; a line each with `--follow`):

```json
{"host": "laptop", "target_host": "hub", "client": "wall", "ns": "agents",
 "terminal": "agent-helper", "session": "agent-helper", "agent": "helper",
 "for_bot": "phone", "at": "2026-11-28T19:10:00Z", "cleared": false}
```

- `host`: where the client is, and the only host that sets its record.
- `target_host`: where the target runs (default `host`). Any host name, including one
  reached only through the hub.
- `agent`: an agent on `target_host`, or `null` for a raw termd terminal (`terminal` in
  namespace `ns` there). For an agent, `terminal` and `session` are its session, when known.
  For an agent on another host, they are asked of that host and left empty if it doesn't
  answer.
- `for_bot`: the one bot the record is meant for, or `null` for any.
- `cleared`: nothing in focus (no target). A client that never had focus reads as cleared,
  with no `at`.

Each record is kept in this host's store (`host_state`, key `focus/<client>`), last change
included. A change is published on `rmux/<host>/focus/<client>`, and the host's bus (`agent
bus run`) answers a query on that key with the current record, as a JSON array of one (a
query on `focus/*` gets every client's). Unlike the host's focus, reading another host's
record doesn't go through `fleet`. Any linked host may read and follow any host's records.
Only the host itself may publish or answer for them: the hub's access list and each leaf's
own say so (`zconfig.rs`). `rmux/<host>/focus` and the client keys don't match each other,
so host-focus followers see no client records. Cleaning up an agent clears and publishes the
client records on its host that point at it.

## `agent run`: heavy jobs

```
agent run build.sh [args...]          # run it in its own memory-limited scope, wait, exit with its code
agent run --slot heavy build.sh       # wait for one of config run.slots.heavy (flock, no polling)
agent run --memory-max 24G --memory-high 20G build.sh
agent run --memory-max 24G --no-limit-ok build.sh   # run even where 24G can't be applied
agent run --list [--all]              # running jobs (all: finished too)
agent run --show 17                   # one job's record, with the script as it ran
agent run --promote build.sh [--as nightly] [--force]   # copy it to the shared scripts dir
agent run nightly                     # run a promoted script by name
```

It takes a script on disk, not a command line. The script is read and validated
up front (and re-read after acquiring any `--slot` so edits during a slot wait
are not missed); before starting, it records a job in the store (`jobs`): id,
path, sha256, the content read, who started it (agent or person), host, cwd and
start time; then what it ran, the unit and the limits systemd applied; then the
end time and exit code (or that it never started, and why: `not_run`).

A local file script runs in place in the directory `run` was started in, so `$0` and
`dirname "$0"` resolve sibling files inside its checkout; `<data dir>/jobs/<id>/script`
(mode 0700, in directories of mode 0700) is saved as the pre-run snapshot with its
`sha256`, and editing a local script while it runs can misbehave. A promoted script
or `--task` run executes its immutable `<data dir>/jobs/<id>/script` copy so the
verified `sha256` cannot change between read and exec. A script with a `#!` line runs
with the interpreter it names (as the kernel would), an executable binary as itself,
anything else with `sh`. `$AGENT_RUN_SCRIPT` holds the original's absolute path,
`$AGENT_JOB_ID` is the job's id, and `$AGENT_RUN_SLOTS` lists any held `--slot` names.

On Linux the script runs as `systemd-run --user --scope --unit
agent-job-<store>-<id>.scope -p MemoryHigh=... -p MemoryMax=... -p MemorySwapMax=...`,
where `<store>` is the first 8 hex digits of the sha256 of the data dir's absolute path
(every store's job ids start at 1, and all stores on an account share one user
manager). Its own scope with `MemoryHigh` and `MemoryMax` (defaults 75% and 85% of RAM)
and `MemorySwapMax=0`, so when memory runs out the job is what gets killed, not the
terminal that started it. The swap limit matters: on a machine with swap (zram counts),
a job over `MemoryMax` alone is never killed, it just swaps. systemd-run 254 and later
get `--expand-environment=no`, so the job's arguments reach it as given.

A job runs exactly once. systemd-run starts a tiny wrapper in the scope that stops
itself before anything of the job runs; `run` waits for that stop (so it knows the scope
exists), reads what systemd applied (`systemctl --user show <unit> -p MemoryHigh -p
MemoryMax -p MemorySwapMax`) and whether the kernel enforces it (the scope's cgroup has
`memory.max` and the rest: it doesn't where the memory controller isn't delegated to the
user's manager), and only then continues the wrapper into the script. What it prints
and records is what systemd applied; a difference from what was asked is said on
stderr. A limit given with `--memory-high`, `--memory-max` or `--memory-swap-max` that
can't be applied, for want of a scope or because systemd or the kernel doesn't hold
it, is an error and nothing runs (exit 1, the record `not_run`), unless `--no-limit-ok`.
Only the defaults fall back: where systemd-run is missing or can't create the scope,
the job runs plainly, without limits, said before it starts and in its record. A
systemd-run that dies in the scope before the script starts (a limit too small to
start anything) is the job's end, never a reason to run it again.

`SIGTERM` or `SIGHUP` to `run` stops the job, `systemctl --user stop <unit>` (or, run
plainly, the same signal to its process), records its end, and exits 128 + the signal.
`SIGINT` reaches the job from the terminal as before; `run` ignores it and records how
the job ended. A runner killed outright (`SIGKILL`) leaves the job running in its
scope; `--list` and `--show` find it ended later, and record when it was found so
(`found_gone_at`) with its end time and exit code unknown (null).

Jobs are non-interactive and run with null stdin (stdout and stderr inherited).
The environment gets `CARGO_BUILD_JOBS=12` unless the caller set it (even to empty),
and inherits `TMPDIR` as set (or leaves it unset for the OS default). Scratch written
to a `tmpfs` `/tmp` counts against the job's memory limits (`MemorySwapMax=0`), so a
job that writes gigabytes of scratch should point `TMPDIR` at disk (for example
`/var/tmp`). Jobs run in parallel unless `--slot NAME` is given. `--slot NAME` acquires one of `N`
host-wide `O_CLOEXEC` `flock(2)` locks configured under `run.slots.<name>` in
`<data dir>/config.json` (`<data dir>/run-slots/<name>-1.lock` .. `<name>-<N>.lock`,
mode 0600, needing no cleanup beyond the lock files). When all `N` slots are busy, `run`
prints who holds the chosen slot (pid, caller, job id, script) and blocks on one slot
(the oldest holder, breaking ties by `pid % N`) with no polling; it may wait while
another slot frees, which is acceptable for small `N`. The slot is acquired after fast
validation and before post-wait script re-read/re-hash, `--task` source sampling, and
job-row creation, and is released automatically by the kernel when `agent run` exits
(detached children do not inherit the `O_CLOEXEC` fd). Lowering `run.slots.<name>`
while higher-numbered slots are held lets active holders drain harmlessly and caps new
acquisitions at the new `N`. Held slot names are exported in `AGENT_RUN_SLOTS`, and a
nested `agent run --slot` requesting an already-held slot fails fast to prevent
self-deadlock. On macOS the script runs
plainly and only the record is kept (an explicit limit is refused there too). Before
each run it also asks systemd to treat g3d-termd's user units as the last to kill
(`ManagedOOMPreference=avoid`), where systemd honours that; it says once if it can't.
It acts only on loaded units named exactly `g3d-termd-<namespace>-<n>.service` as
systemd lists them, never on a unit an alias led to or a not-found stub, and says when
it couldn't check that systemd-oomd sees the preference. systemd-oomd honours the
preference only on cgroups owned by root or by the owner of the cgroup it monitors;
where it monitors the root-owned user slice, a user's own units are not heeded, and
`run` says so. The job's own limit is what protects the terminal there.

Promoted scripts live in `<data dir>/scripts/<name>`, with the sha256 recorded at
promotion in the store (`scripts`). The record is what counts: running `<name>` reads
the file once and refuses it unless its sha256 is the recorded one; promoting a
different script under a recorded name needs `--force` whatever the file holds now
(edited or removed); promoting the recorded script again writes its file back.

## `agent skill install`

```
agent skill install                      # every harness found on this machine (CLI on PATH, or its config dir)
agent skill install --harness claude|agy # install for that one, found or not
agent skill show                         # print the skill text
```

One short text (`agent_service::skill_text`, `crates/agent-service/src/service/instructions.rs`)
teaches a harness how to use `agent`: a map to `agent help`, not a manual. Claude Code
gets `<config dir>/skills/agent/SKILL.md` (`$CLAUDE_CONFIG_DIR`, else `~/.claude`) and
the hook (`agent hooks install`, backing up `settings.json` to `<data dir>/backups/`);
`agy` gets `~/.gemini/config/skills/agent/SKILL.md`. Files that already match are left
untouched. A spawned agent's briefing (`instructions.md`) is built from the same text
plus who it is and who started it.

## Revive

```
agent revive helper                     # bring an ended agent back on its own conversation, re-briefed
agent revive helper --handoff docs/lanes/helper.md
```

`revive` is `resume` plus the handover: it continues the agent's own conversation
(claude or agy), or, when a person already restarted the CLI in the agent's pane, takes
that running session as the agent's without launching anything. Then it sends the
re-brief: where its handoff doc is and that it should read it and carry on, and
that it need not message or announce itself unless it was mid-task or has
something to report. The handoff doc is the agent's state key `handoff` (set by
`spawn --handoff FILE` or `agent state set`), else `docs/lanes/<name>.md` under
its cwd when that exists; with none, the re-brief says that it was revived and
not to announce itself unless mid-task or reporting.

Revive never kills what it hasn't identified. It decides from the pane:

- **Take over** a CLI of the agent's backend it has identified: a process under the
  pane's shell, run by the same user, whose executable (resolved, not its argv text;
  for a script, the interpreter its `#!` line names running it) is the backend's CLI on
  PATH, in an interactive session (not `agy changelog`, `claude -p`, `claude auth
  login`). For Claude only a session Claude Code's session registry proves (pid and
  start time) counts. The process's pid and start time are checked again just before
  the record changes, and the change (old run closed, new run opened, the old run's
  status, reply and transcript cleared unless it runs the same session) is one store
  transaction. The taken-over agent then obeys send's rules like any other: messages
  are held while it is busy or at a dialog, held ones go first, and the deliverer types
  them once it is at its prompt. An agy started by hand has no hooks, so its status is
  read off its screen (its idle prompt, agy 1.5's mode hint included; its input box
  under a busy footer is processing; no box, as under the feedback survey, is
  unknown), and once its process is gone the agent reads `ended (quit)`.
- **Resume** when its session is gone, or the pane's shell sits at its prompt with no
  child processes.
- **Refuse** anything else (a process it can't identify, or a pane it can't read),
  naming the pid and command and saying what to do: look with `agent capture`, quit
  it and revive again, or `agent resume` to replace it knowingly.

The re-brief waits (up to 15s) for the agent to be at an idle prompt with an empty
input line, then goes in as `send` sends it, after any messages held for it;
otherwise it is held and goes in once the agent is (an agent resumed into a folder its
CLI hasn't trusted gets it once `agent approve` answers the trust prompt). It names the
doc's path, never its content. `--handoff FILE` takes a relative path from where revive
runs, a relative state key from the agent's directory; both are resolved with the
filesystem (symlinks, then `..`) and must be regular files. A state key that names
something else is an error before anything happens, naming the key and the path; it
never falls through to `docs/lanes/<name>.md`.

## Friction kinds and `_result` for agy

`friction add --kind` also takes `brief` (a brief was unclear), `handover` (a handover
lost something) and `skill` (the skill or briefing misled). An agy agent's final reply
for a turn is stored as `_result` at its Stop hook, read from its transcript, so
`agent state get <agy agent> _result` works as for Claude.
