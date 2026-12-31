# rmuxai

`agent` is a CLI that runs AI coding agents (Claude Code, agy, or any
CLI you describe in JSON) in their own `g3d-termd` sessions, and lets them
coordinate: spawn helpers, message each other, wait on each other, share
state. You can attach to any session to watch an agent work, and steer it
from your own terminal with the same commands the agents use.

What it adds over a pile of terminal windows:
- **Status from the CLIs themselves.** For Claude Code and agy, status
  (idle, processing, waiting on a permission prompt, ended) comes from the
  CLI's own hooks and session records, not from scraping the screen. A
  coordinator can wait for a helper's turn to end, then read its reply.
  `agent help status` and [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#statuses-and-end-reasons)
  explain each status and end reason.
- **Prompts you can answer remotely**, after seeing the full tool call:
  `agent status -v`, then `agent respond NAME approve|deny [--expect <tool>]`.
- **A friction box.** Agents (and people) file what got in their way with
  `agent friction add`; resolved entries are the tool's changelog.
- **A bus across machines, fleet view, and memory-scoped jobs.** Pair hosts
  like SSH keys, address agents as `name@host`, see stuck agents and stale
  handoffs in `agent fleet`, and run heavy builds in memory-limited scopes
  with `agent run`.

Agents learn the tool from [`CLAUDE.md`](CLAUDE.md), the manual they read
(its reference half is in [`docs/CLI-REFERENCE.md`](docs/CLI-REFERENCE.md)
and [`docs/HOSTS.md`](docs/HOSTS.md)).
How it works inside: [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md) and
[`docs/FLEET.md`](docs/FLEET.md).

## Install

Needs Rust 1.96+ and `g3d-termd` (`g3d` for interactive `agent attach`). The
CLIs you want to run (`claude`, `agy`) must be on your `PATH`.

```bash
make build                     # builds bin/agent
make install                   # installs it over the agent on PATH, else ~/.local/bin (BINDIR=… to choose)
```

The bus between machines needs one more program, `agent-busd` (the server
`agent bus run` starts, an embedded Zenoh router), beside `agent`. `make
build` and `make install` build and install both. Everything on one machine
works without the bus.

A binary built here names no path into the machine that built it: every release
build (`make build`, `build-tools`, `macos`, `arm64`) remaps the home
directory, cargo's home and the checkout out of it, then reads each binary back
and stops before copying one that still names where a source file sat on that
machine (`crates/xtask/src/release.rs` says how; `make read-back` checks any file).

All data lives next to the binary, in `.rmuxai/` (the database, promoted
scripts, practice snapshots, logs, per-agent files, bus keys). Here that's
`~/.local/bin/.rmuxai/`, with `agent-busd` beside `agent`. Each copy of the
binary has its own data, so use one copy per machine. Delete the folder to
reset.

A static `linux-arm64` binary: `make arm64` builds `bin/linux-arm64/agent`
(needs `cargo-zigbuild` and the `aarch64-unknown-linux-musl` target). There is
no Windows build; use Linux under WSL.

Register Claude Code's global hook (and apply your Practice Store rules and
skills, including the `agent` skill, to Claude Code and agy):

```bash
agent hooks install            # adds "<this binary> hook" to ~/.claude/settings.json
agent hooks status             # per event: installed, missing, or another binary's
agent practice apply           # unpacks rules and skills (including agent SKILL.md) for detected harnesses
```

Claude Code then runs `agent hook` for every session on the machine. It
works out from the running processes whether the session is an agent's:
an agent's gets its status reported, held messages handed over, and dream/act
confinement enforced when confined; any other session is only recorded, so
`agent sessions` can say how it ended, and hears from the hook only when it
starts a subagent your practice rules name (`subagents`, in
`docs/CLI-REFERENCE.md`).
`install` leaves your other hooks and settings alone, backs the file up to
`.rmuxai/backups/` first, and does nothing when it's already current;
`agent hooks remove` takes the entries out. `agent spawn --backend claude`
refuses until the hook is installed. Sessions already running pick the
change up when restarted.

### macOS

Build on the Mac with `make macos`, then `make install`, if the Mac will link
to another machine over the bus. macOS only lets a process reach the local
network if it holds the Local Network permission, and processes inside a
background `g3d-termd` daemon can't inherit one from your terminal: the bus
link fails with `no route to host`, and macOS shows no alert. `agent-busd` is
the process that dials the LAN, so it must be a build with an embedded
`Info.plist` and an Apple-issued signature (the one from `make
macos` is); `make macos` here embeds the same `Info.plist` into `bin/agent`
and signs it under the same identifier.

- It signs with the first code-signing identity in your keychain; pick one
  with `make macos CODESIGN_IDENTITY=...`. An Apple Development or
  Developer ID certificate works; ad hoc signing doesn't keep the grant.
- Signing needs the login keychain unlocked in the Mac's GUI login session
  (over SSH, a `g3d-termd` daemon started over SSH fails in `codesign` with
  `errSecInternalComponent`). Run `make macos` in a terminal on the Mac, or in
  a `g3d-termd` daemon started from the GUI session (see
  [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#signing-over-ssh)).
- On the first `agent bus start`, macOS asks to allow "rmuxai" to find
  devices on the local network: allow it. The grant survives rebuilds.

A plain `make build` is fine on a Mac that only runs agents locally, or that
is the hub (accepting links needs no permission).

## Quick start

Run `agent` alone to see where you are:

```console
$ agent
You are a person at a terminal, on host laptop.
Agents here: none yet.
Bus: not set up (only needed to reach other hosts: agent bus --help)
Start with: agent spawn <name> --backend claude, then agent send <name> "<task>". All commands: agent help
```

Spawn a Claude agent. It starts in the current directory, with that
project's Claude settings:

```console
$ agent spawn helper --backend claude
Spawned agent helper (session agent-helper, backend claude).
It has no task yet: agent send helper "..."
It is idle: ready for a message.
```

Watch or steer it any time with `agent attach helper`, which takes a transient
lease (`g3d attach --take --restore --if-vacant` on `g3d-termd` 1.9, restoring
the previous size and prior owner on detach or disconnect; `--no-take`,
`--watch`, and `--force` change the mode; press `Ctrl-\` twice to detach).
`agent spawn --attach` spawns and attaches in one step with durable size
ownership (`g3d attach --take`). Give it a task, and wait for the turn that
message starts:

```console
$ agent send helper "Run the shell command: curl -sI https://example.com" \
    && agent wait helper --for idle,waiting --next --timeout 10m
Sent to helper (it was idle).
helper: waiting
hint: helper is asking: permission: Bash: curl -sI https://example.com; agent status helper -v shows all of it, then agent respond helper approve or agent respond helper deny
```

`waiting` means it is blocked on a person: here, a permission prompt. See
exactly what it wants to run, then answer:

```console
$ agent status helper -v
helper: waiting
  source: native
  event:  PermissionRequest (1s ago)
  detail: permission: Bash: curl -sI https://example.com
  tool:   Bash
  input:  command: curl -sI https://example.com
          description: Fetch HTTP headers from example.com
$ agent respond helper approve --expect Bash
Approved helper's Bash prompt (permission: Bash: curl -sI https://example.com).
```

`--expect Bash` refuses if a different prompt replaced the one you read.
`agent respond helper deny` answers no (for Claude, that cancels the turn).
Wait again, then read its reply:

```console
$ agent wait helper --for idle,waiting --timeout 10m
helper: idle
$ agent state get helper _result
example.com answered `HTTP/2 200`; ...
```

`_result` holds a Claude or agy agent's latest reply; it is empty while a turn
is running. When you're done:

```console
$ agent cleanup helper
cleaned up "helper": killed session agent-helper; removed its record, state, queued messages, and files; its log stays (agent logs helper)
```

Other ways in:
- `agent spawn builder --backend claude tasks/build.md` sends the agent a
  request to read that file as its first message.
- `agent spawn lead --backend claude --resume <session> --attach` brings
  a Claude or agy session you ran in a terminal into the workgroup: quit
  that CLI, and the agent continues the same conversation in its own
  session, in the directory it ran in, where `agent send` reaches it.
- `agent send` to a busy Claude or agy agent holds the message (`Held for
  helper until its turn ends`) and a hook hands it over: Claude's Stop when
  the turn ends, agy's PostInvocation when its current step ends;
  `agent send helper --now "..."` types it in at once instead.
- `agent wait a b c --for idle,waiting --next` waits on several agents at
  once and prints a line as each one gets there (`--any`: the first).
- `agent wait --any --for waiting` blocks until any agent on the host is at
  a prompt and says which one and what it's asking; `agent wait --follow
  --for waiting` prints each new prompt until Ctrl-C, for a spare terminal.
- `agent spawn builder --backend claude --handoff docs/lanes/builder.md
  tasks/build.md` records the agent's handoff doc; `agent restart builder`
  restarts it at a turn boundary (or brings an ended agent back) on fresh
  rules/CLI and re-briefs it from that doc, and `agent resume builder`
  continues an ended session without a re-brief. A Claude session is named
  `<agent>` at launch; an agy conversation is renamed after its first turn.
- `agent run build.sh` runs a heavy build or test script in its own
  memory-limited systemd scope (recording the script, sha256, limits, and exit
  code in `jobs`) so an OOM kills the job instead of the agent's terminal.
- Agents run these same commands. An agent's helpers show nested under their
  parent in `agent fleet`. Any agent may resume, restart, or clean up any agent
  (not itself, for cleanup); by custom it cleans up the helpers it spawned and
  leaves others' alone unless asked.

Every command has details and tested examples in `agent help <command>`.

### Other backends

Built in: `claude`, `agy`. Anything else is a JSON file:

```json
{
  "name": "my-cli",
  "launch_command": "my-cli --some-flag",
  "init_message_format": "Please read %s",
  "idle_pattern": "^> $",
  "processing_pattern": "(Working|Thinking)"
}
```

```bash
agent spawn worker --backend-config my-cli.json
agent status worker --backend-config my-cli.json   # pass it again: it isn't remembered yet
```

Status for custom backends comes from matching these patterns
against the screen, so it can be `unknown`.

## Two machines

Each machine runs one bus; one machine, the hub, accepts links from the
others. Pairing copies only public material. This example links a Linux hub
at `192.0.2.10` and a Mac named `mac`.

**1. Create identities.** On the hub, give the address peers will dial:

```console
hub$ agent bus init --url tls://192.0.2.10:7422
Created bus identity for host "hub" in ~/.local/bin/.rmuxai/bus
Public bundle: ~/.local/bin/.rmuxai/bus/hub.pub.json
  key UDZ7HRETTSGNRVHUYNVXT7RC…, certificate pin e4ff45de0734748eb8ad951c…
Copy it to each peer and run `agent bus trust` there.
```

On the Mac (and any other machine): `agent bus init`, no `--url`.

The host name is `AGENT_HOST` if set, else the machine's name: on macOS its
LocalHostName (Sharing settings), elsewhere the short hostname. An identity
is bound to the name it was created with, and once it exists that name is
the default, so a network that renames the machine (macOS can become "Mac")
doesn't change it.

**2. Exchange bundles and trust them.** Copy each `<host>.pub.json` to the
other machine (`scp`, or `agent bus export` prints it), then on each:

```console
mac$ agent bus trust hub.pub.json
Trusted "hub": key UDZ7HRETTSGNRVHUYNVXT7RC…, certificate pin e4ff45de0734748eb8ad951c…
This host will link to it at tls://192.0.2.10:7422 (unless it is the hub).
The bus isn't running; agent bus start applies the change.
```

(If the bus is already running, `trust` reloads peer trust live without
restarting it.)

Compare the key and pin with what `bus init` printed on the other machine.
They are what each side pins; a mismatch means you copied the wrong file.

**3. Open the port on the hub.** Peers dial TCP 7422. With ufw:

```bash
sudo ufw allow from 192.0.2.0/24 to any port 7422 proto tcp
```

**4. Start.** The bus runs in the `g3d-termd` session `rmux-bus` (namespace `agents`):

```bash
hub$ agent bus start --listen 0.0.0.0:7422
mac$ agent bus start
```

**5. Check.**

```console
hub$ agent bus status
hub: bus running (clients on unixsock-stream//home/user/.local/bin/.rmuxai/bus/bus.sock)
  hub, accepting peer links on 0.0.0.0:7422
  linked peers: 1; trusted: mac
  remote ops allowed: status, capture, send, respond, keys, spawn, logs, resume, fleet, manage, roster, stage, state, index, tasks, practice, cleanup, revive, restart, stream, transcript
```

Then address agents on the other machine as `name@host`:

```bash
agent fleet --host hub
agent send builder@hub "run the tests"
agent wait builder@hub --for idle,waiting --next --timeout 30m
agent status builder@hub -v
agent respond builder@hub approve --expect Bash
agent deliver builder@hub            # type its held messages now, if it is at its prompt
agent logs builder@hub --talk        # what it did and said, from its transcript
agent logs builder@hub --screen      # its screen
```

Peers may call only the ops in `--remote-ops`, which defaults to symbolic
`default` (every op in `DEFAULT_REMOTE_OPS`; `agent bus ops` lists them, and
`all` also resolves symbolically to every op). Open `keys`, `spawn` and `resume`
are served to peers by default: a linked host can type into terminals on the hub
and start processes there as the bus's user (spawn an agent, then answer its
prompts). To narrow that, give the hub an explicit list: `agent bus restart
--remote-ops status,capture,send,respond,logs,fleet,manage,roster,state,tasks,stream`
(`remote ops allowed` then lists it). The bus saves its settings, so a later
`agent bus start`, after a reboot say, runs with the same policy (on Linux,
`agent bus service install` makes a systemd user unit start it at boot, and
`--resume a,b` resumes those agents after it): symbolic `default`/`all` stays
symbolic across upgrades so new default ops are served automatically, while an
explicit saved list stays as saved until changed (`agent bus restart --remote-ops
default` switches back to the rolling default set).
`agent spawn builder@hub --backend claude --cwd /home/user/project` starts
one on the hub; `--cwd` and a task file are paths on the hub.
`agent resume builder@hub` starts an
ended agent there again, `agent logs builder@hub` prints what `agent
logs` prints there, and `agent state get builder@hub _result` (or `agent
state list builder@hub`) reads its state as a local read would, with
secrets in the values redacted. `agent attach builder@hub` opens its session
in your terminal over the bus byte stream (`<data dir>/bus/stream.sock`, op
`stream`, with local `g3d --fd`); external `g3d-termd` viewers dial
`stream.sock` directly. `agent cleanup builder@hub` cleans it up remotely over
the bus; `state set` and `state clear` are per host (ask the agent to set what
you need, or run them there). The bus's security model
(TLS 1.3 with pinned certificates, a key per host, no shared secrets) is
described in [`docs/HOSTS.md`](docs/HOSTS.md) and
[`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

**Later changes.** `agent bus untrust <host>` drops a peer (its bundle and
ssh destination) and reloads the running bus live without restarting; run it
on both sides. `agent bus one-way <host> on`, on the hub, lets the others
reach a host that may reach none of them (a public server, say).
`agent bus rename <new-name>` renames this host, keeping its
keys, restarts its bus as the new name, and prints what each peer runs to
follow it:

```console
mac$ agent bus rename studio
Renamed this host's bus identity from "mac" to "studio" in …/.rmuxai/bus
  same key UCITKEFZEAI3UG7XFYNTEKYMUCZNV4YY…, certificate pin f890ca201cadbb67a402a2c2…
…
  on hub: agent bus trust studio.pub.json --renames mac
hub$ agent bus trust studio.pub.json --renames mac
Trusted "studio" as mac renamed: same key UCITKEFZEAI3UG7XFYNTEKYMUCZNV4YY…, certificate pin f890ca201cadbb67a402a2c2…
```

`trust --renames` refuses a bundle whose keys aren't the old name's,
updates the hub's references to the old name, and reloads the running bus
live. `agent bus restart` restarts the bus with the settings it runs with
(used for `--remote-ops`, `--listen`, or binary upgrades).

On the Mac, use a `make macos` build (see [macOS](#macos)). Without one, the
bus prints a note about it in its `rmux-bus` session
(`g3d --ns agents attach --take rmux-bus`).

## Seeing what's going on

| Command | Shows |
|---|---|
| `agent` | Who you are, this host, your agents and their status (and held messages), the bus, messages held for you |
| `agent fleet [--host H] [--json] [--flat] [--report]` | Agent tree across this host and trusted peers with stuck flags, focus, running jobs, stale handoff docs, friction, and optional 7-day `--report` ([`docs/FLEET.md`](docs/FLEET.md)) |
| `agent focus [NAME] [--clear] [--host H] [--follow] [--json]` | Show, set, or follow which agent has focus on a host (over the bus, or polling this host's store) |
| `agent run --list [--all]` / `agent run --show ID` | Running (or finished) `agent run` jobs, limits, exit codes, and the exact script run |
| `agent status NAME -v` | Status and what it means, where it came from, last event, and a pending prompt's full tool call |
| `agent hooks status` | Whether Claude Code runs this binary's hook on every event, and the hook's last errors |
| `agent logs NAME` | What it did, from its CLI's own transcript: prompts, thinking, tool calls, replies (works after cleanup). `--screen` (`--raw`, `--json`) shows the live terminal screen; `--terminal` prints the raw terminal log |
| `agent wait --follow --for waiting` | A line each time any agent here is at a new prompt, with what it's asking |
| `agent events` | Status events as they're reported (needs a running bus); `--all-kinds` adds spawns and removals, Claude sessions, store changes and hosts up and down |
| `agent sessions [--json] [--all\|--limit N] [--since 2h] [--project P]` | The agent sessions on this host, newest 25 by default (`--json`: all), workgroup agents' and the Claude Code, agy and Kimi sessions people ran, in one shape ([`docs/EVENTS.md`](docs/EVENTS.md)) |
| `agent transcript NAME --follow` | One session's events (by agent name, session id or path) as JSON lines, live: what a display reads ([`docs/EVENTS.md`](docs/EVENTS.md)) |
| `agent friction list` | Open requests and complaints about the tool |

```console
$ agent logs helper --lines 3
18:31:19 prompt Run the shell command: curl -sI https://example.com
18:31:21 tool   Bash: curl -sI https://example.com → ok (11 lines)
18:31:35 say    example.com answered `HTTP/2 200`; Cloudflare served it from cache (`cf-cache-status: HIT`) as `text/html`. Here are th…
```

Most commands take `--json`. Results go to stdout, hints to stderr (`-q`
drops them). Exit codes: 0 done, 1 failed, 2 `wait` timed out, 3 `friction
add` found a similar entry (`agent run` exits with its script's exit code).

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Bus on the Mac never links; `.rmuxai/bus/bus.log` says `no route to host` | macOS blocks LAN connections from `agent-busd` in a background daemon without its own Local Network permission | `make macos && make install` on the Mac, allow the alert on the first `agent bus start` |
| `make macos` fails in `codesign` with `errSecInternalComponent` | The shell isn't in the Mac's GUI login session (where the login keychain is unlocked) | Build in a terminal on the Mac, or in a `g3d-termd` daemon started in the GUI session |
| `no bus answering for host "X"` | X's bus is down, not linked to yours, or doesn't allow that op | `agent bus status` on both machines; check the firewall and the `--url` in the hub's bundle |
| `agent fleet` shows a linked host as `unreachable` | Its bus doesn't list `fleet` in `--remote-ops` (an explicit saved list wins over the defaults) | On that host: `agent bus restart --remote-ops default` (or `<its list>,fleet,manage,roster` to stay narrowed) |
| `agent bus status` says not running, though `rmux-bus` exists | The session name is shared by every data dir; another copy of `agent` owns it | Use that copy, or stop its bus first |
| A held message hasn't arrived | The agent's turn (agy: its current step) is still running, or ended with no hook (Esc, Ctrl+C, deny), or something covers its input line (`it isn't on screen`) | `agent status NAME -v` shows `held:`; a deliverer types it 10s after the turn ends; `agent deliver NAME` (or `NAME@host`, over the bus) types it now if the agent is at its prompt; `agent logs NAME --screen` shows what covers the input line |
| Agent stays `waiting` | A permission prompt, or a question for the user | `agent status NAME -v`, then `agent respond NAME approve\|deny`; for a question (e.g. AskUserQuestion), `agent logs NAME --screen` and `agent respond NAME <reply>` |
| `send` refused | The agent's session has ended, or it is at a dialog (the Enter would answer it) and the message can't be held (`--now`, or not a Claude or agy agent) | Answer the dialog first; for an ended agent, `agent resume NAME` or `agent restart NAME`, or `agent logs NAME` then `agent cleanup NAME` |
| Status `ended (...)` or the session is gone | No CLI runs the agent's session any more: `quit` (it ended and said so), `gone` (it crashed, `g3d-termd` was stopped, or the machine rebooted), ... ([`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md#statuses-and-end-reasons) lists them all) | `agent resume NAME` continues its session (claude and agy), `agent restart NAME` continues it and re-briefs from its handoff doc, `agent resume --all` resumes every one a reboot ended (`--dry-run` first); `agent logs NAME` shows how it ended; `agent cleanup NAME` removes the record, `agent cleanup --ended` every ended one (`--dry-run` first) |
| After `agent restart`, an agy agent says it runs without hooks | A person started `agy` by hand in its pane, without `agent`'s `--add-dir` hooks | Quit `agy` in its pane and run `agent restart NAME` again so `agent` launches it |
| `agent run` says `runs without memory limits` or `couldn't ask systemd to spare g3d-termd's units` | On macOS or Linux without a user `systemd` manager, jobs run plainly with provenance only; where `systemd-oomd` watches the root-owned user slice, user `g3d-termd` units carry no `user.oomd_avoid` xattr | On Linux with a user `systemd`, the job's own `MemoryMax` + `MemorySwapMax=0` scope protects the terminal (`agent run --show ID` shows what applied) |
| `spawn --backend claude` says Claude Code's settings don't run this binary's hook | The global hook isn't installed, or runs another copy of `agent` (one hook serves one binary: its store hears the sessions) | `agent hooks install`; for another copy, spawn with the copy the hook runs, or `agent hooks install --force` (that copy's agents then stop reporting) |
| A Claude agent's status never changes, or held messages never arrive | Its CLI started before `agent hooks install`, or the hook is failing | `agent hooks status` shows the last errors; restart the agent's CLI to load the hook |
| A session `agent-NAME` with no agent record | Leftover session | `g3d --ns agents kill agent-NAME` |
| Status `unknown` | Custom backends have no hooks; the screen matched no pattern | `agent logs NAME --screen`; adjust the backend's patterns |
| A long message arrives in Claude as pasted content | Claude takes typed input over 800 characters, or with 3+ line breaks, as a paste, i.e. material. `send` hands such a message over by hook instead, but only to a Claude CLI the hook reaches | `agent hooks status`; restart the agent's CLI (`agent resume`) so it runs the hook |
| `send` says it typed a short line in place of the message, but the hook didn't take the whole message | The hook doesn't reach the session the agent's conversation runs in now | `agent status NAME -v` (a session sent to the background with `/bg` is followed through its transcript; `agent hooks status` shows hook errors) |
| `send` says the message is still in the input box after 3 Enters; `status` shows `unsent:` | Claude took each Enter as a newline or ignored it. `send` waits for the box to show the text before pressing Enter, and presses again while it stays (see ARCHITECTURE, "Submitting a typed message") | Don't send it again: `agent logs NAME --screen` shows it, `agent keys agent-NAME --key Enter` submits it |

Known gaps are listed in [`docs/CLI-REFERENCE.md`](docs/CLI-REFERENCE.md) ("Warts"); open requests are in
`agent friction list`. If the tool gets in your way, `agent friction add
"..."`. Duplicate reports are closed with `agent friction resolve ID --dup OTHER_ID`.

## Licence

Copyright (C) 2026 tikimcfee.

This program is free software: you can redistribute it and modify it under the terms of the GNU
Affero General Public License as published by the Free Software Foundation, either version 3 of
the License, or (at your option) any later version. It comes with no warranty. `LICENSE` is the
full text. Everything before the commit that added `LICENSE` declared the MIT licence in
`Cargo.toml`, and stays under it.

In plain words (a summary; the licence text is what binds): make what you want from it, and what
you make from it stays open. Pass a build on, or run a changed version for other people over a
network, and they are owed your source under these same terms. No closed binaries. The licence
does not reach what you make by using it (what your agents write).

Code from other projects keeps its own licence. The crates under `vendor/` are Zenoh's, patched
(`vendor/README.md`), and remain under theirs (EPL-2.0 OR Apache-2.0).
