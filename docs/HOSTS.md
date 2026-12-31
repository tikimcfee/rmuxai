# Other hosts and the bus

Reaching agents on other hosts and setting up the bus, split out from
`CLAUDE.md`, whose core loop works the same with `NAME@HOST`.
`docs/CLI-REFERENCE.md` has the rest of the reference.

## Other Hosts

Each machine has a host name on the bus: `AGENT_HOST` if set, else the
name its bus identity has (`agent bus rename` changes it; a former name in
`AGENT_HOST` means the current one), else the machine's name (on macOS
its LocalHostName, which the network doesn't change; elsewhere the short
hostname). Address an agent on another
host as `name@host`:

```bash
agent fleet --host hub
agent status helper@hub -v
agent send helper@hub "run the tests"
agent wait helper@hub --for idle,waiting --next --timeout 30m
agent logs helper@hub --screen --lines 100
agent respond helper@hub approve --expect Bash
agent spawn helper@hub --backend claude --cwd /srv/project tasks/build.md
```

`agent index search` works on every host: a host with no index of its own
asks, over the bus, every host whose index answers (`--host H` asks one).
Each answer says which host's index it came from, what that index holds of
each project (branch, commit, when it last read it), and whether each file
here matches the one indexed (`same here`, `differs here`, `not on this
host`). The answering host logs what found nothing; `agent index misses`
lists it there. Its ids open the same way: `agent index show ID@HOST`
(and `tree`, `related`; or `--host H`) reads that host's index, by id,
never by path, and a host with no index asks every one that answers.

`status`, `logs` (including `--screen`), `state get`, `state list`, `send`,
`deliver`, `wait`, `events`, `respond`, `keys`, `spawn`, `resume`, `restart`,
`cleanup`, and `attach` take `name@host` (`spawn` also takes `--host hub`).
Host names match ignoring case for this host and the peers it trusts (a hub
trusts every peer): `@mac-studio` reaches `Mac-Studio`. A host known only
through the hub is reached by its exact name; a "no bus answering" error names
the hosts this one knows. Not across hosts: `state set` and `state clear` (they
change this host's state only: have the agent set it, or run them on that host)
and `cleanup --ended` (run it on that host).
The other host's bus serves only its `--remote-ops`, which by default is
every op (`keys`, `spawn`, `resume` and `cleanup` included): with
those, a linked host can type into terminals, start processes there as its
user, and stop its agents. A host
narrows the list with `agent bus restart --remote-ops <list>`, and refuses
the ops it leaves out. A list saved by an earlier `agent` (`bus/settings.json`)
stays as saved, so such a host serves the old default until its bus restarts
with the whole list (`agent bus status` there names the ops it leaves out,
and the restart that adds them). "no bus answering for host X" means that host's bus is
down, not linked, or doesn't serve that op.

`agent keys --terminal T [--ns NS] [--host H] "text" [--no-enter] [--json]`
types into any `g3d-termd` terminal by its id, an agent's or not, on this
host or (`--host`) another: in namespace `NS` (default: the one that host
runs its agents in; `default` goes too). It attaches as a writer
(termd's `attach` role, never `own`) and presses Enter after the text
unless `--no-enter`. It prints that it typed, or says why not and exits 1;
`--json` prints `{"typed":true}` or `{"typed":false,"reason":...,"error":...}`,
the reason being `no_terminal`, `input_full` (the program hasn't read its
earlier input and termd's buffer is full), `unanswered` (no bus answered:
the host is down, not linked, or doesn't serve `keys`), or `error`. To
another host it rides the `keys` op, which a host serves unless its
`--remote-ops` leaves it out; serving it lets every linked host type into
any terminal there, a person's own shells included.

A remote spawn's `--cwd` and task file are paths on that host (`--cwd`
absolute; without it, the agent starts in that user's home directory). `--resume`,
`--attach`, `--backend-config`, `--skip-permissions`, and
`--trust-workspace` are refused: run spawn on that host for those. A host
that serves `spawn` lets every linked host run commands there as its user
(spawn an agent, then answer its prompts). Spawned by agent `lead` on `laptop`, its
parent there is `lead@laptop`, and it replies with `agent send
lead@laptop`; spawned by a person, it has no parent. Spawn prints the agent as
`name@host` with its status, so `agent wait helper@hub` follows it.

```bash
agent logs helper@hub --lines 20     # what logs prints there, same flags
agent logs helper@hub --talk         # read in parts there: --talk, --grep, --start, --since
agent resume helper@hub              # that host's own resume, over its resume op
agent cleanup helper@hub             # that host's own cleanup, over its cleanup op
```

`logs name@host` returns what `agent logs --scrub` prints on that host,
redacted there before it leaves (secrets replaced in place, pasted blocks
labelled as data; with `--terminal`, the terminal log's lines with their
secrets replaced), cut to fit a bus message (512 KB; the newest events are
kept, and stderr says how much was left out). `--talk`, `--grep`, `--start`,
and `--since` (resolved here) go along, and that host picks the events.
`cleanup name@host` runs that host's cleanup of the name, with its
refusals (an agent can't clean itself up), and prints its lines under the
host's name; that host's command log records who asked, from which
verified host. `resume name@host` runs that host's resume, so its
refusals are that host's (not claude or agy, no session, not ended); like
`spawn`, it starts a process as that host's user, and like a remote spawn it
refuses `--skip-permissions` and `--trust-workspace` (run resume on that host
for those).

```bash
agent attach helper@hub              # opens over bus stream.sock with local g3d --fd
agent attach helper@hub --no-take    # same --no-take, --watch, --force flags as local attach
agent resume helper@hub --attach     # resumes via bus RPC, then attaches durably over stream.sock
agent bus ssh hub hub-ssh            # optional ssh destination mapping for direct ssh access
```

`attach name@host` and `resume name@host --attach` connect directly to the
remote host's `g3d-termd` over the bus byte stream (`<bus_dir>/stream.sock`,
requiring `g3d-termd` 1.10 / `g3d --fd` and `stream` in the target host's
`--remote-ops`, on by default):

- `attach name@host` resolves the agent's `(namespace, session)` over the bus,
  checks ownership over a short-lived probe stream for default transient attach
  (exit `4` with the owner and `--force`/`--no-take` hint), dials `termd/<ns>`
  on `stream.sock`, and runs local `g3d --fd N` as a foreground child with
  signals forwarded. If the remote `g3d-termd` upgrades or the bus link drops
  (`g3d` exit `75` after reaching Live, or `76` before Live), `attach` redials
  automatically on events — immediately when the link stays up, or on the next
  `watch_links` link-up event when the link drops — passing `--if-vacant` so it
  never steals ownership taken meanwhile (`Ctrl-C` stops waiting while offline).
  Only consecutive before-Live failures (`76`) count toward the 3-redial
  immediate bound, and any Live session (`75`) resets it so long-lived sessions
  survive any number of remote `g3d-termd` upgrades (older `g3d` binaries
  without `g3d capabilities --json` fall back to capping immediate redials at 3
  between `watch_links` transitions).
- `resume name@host --attach` calls the remote host's `resume` op over the bus
  and then attaches over `stream.sock` in durable `--take` mode.
- Hosts not linked on the bus fail with a clear bus error rather than trying
  SSH. `agent bus ssh <host> [<dest>]` maintains a peer SSH destination lookup
  table (`bus/ssh.json`, shown by `agent bus status`) for direct `ssh` access
  during maintenance or when `--remote-ops` omits an op.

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
agent bus ops --json                            # ops compiled into this build and default remote ops
```

The bus runs in `g3d-termd` session `rmux-bus`. Peer trust changes (`agent
bus trust`, `untrust`, and `trust --renames`) reload a running bus live over
its local `reload_trust` queryable without restarting (`--no-reload` skips
the live reload). `agent bus restart` restarts it with the settings it runs
with (`--listen`, `--remote-ops`). Give restart one of those flags
to change just that setting (`--remote-ops` takes `default`, `all`, or an
explicit comma list). `start` and `restart` save the settings
(`bus/settings.json`), and a later `agent bus start` without flags uses them,
so after a reboot the hub listens and peers may call the same ops as before
(symbolic `default`/`all` automatically picks up newly added default ops on
future upgrades, while an explicit list stays pinned until changed).

To have the bus come back by itself after a reboot (Linux `systemd --user` or
macOS `Aqua` LaunchAgent):

```bash
agent bus service install                    # systemd unit (Linux) or LaunchAgent (macOS)
agent bus service install --resume lead,lead-build   # and resumes those agents
agent bus service status                     # what is installed and whether it runs
agent bus service remove
agent doctor                                 # read-only audit of bus, termd, desk, units, practice
```

On Linux, `service install` writes `rmuxai-bus.service` in
`~/.config/systemd/user`; on macOS, it writes `com.rmuxai.bus.plist` in
`~/Library/LaunchAgents` (must run in the `Aqua` GUI session). Both run
`agent bus run --saved` (the bus with its saved settings). With no bus running
it starts at once; a bus already running in session `rmux-bus` is left alone,
and `agent bus stop` then `agent bus start` hands it to the service (or the
next boot/login does). While the service runs the bus, `bus status`, `start`,
`stop`, `restart` and `rename` go through `systemctl --user` / `launchctl`
instead of the session; Linux logs to the journal (`journalctl --user -u
rmuxai-bus`) and macOS logs to `~/Library/Logs/com.rmuxai.bus.err`.
`--resume a,b` (or `--resume-all`, for `agent resume --all`) writes
`rmuxai-resume.service` (Linux: runs once per boot after the bus) or
`com.rmuxai.resume.plist` (macOS: runs at `Aqua` GUI login, unordered against
`com.rmuxai.bus`); `--no-resume` removes it. Linux units start at boot only
with linger on (`loginctl enable-linger`). `--dry-run` prints the units/plists
and commands and changes nothing.

`agent doctor` runs a read-only live audit across the installed `agent` +
`agent-busd` binaries, `config.json`, bus service + linger/Aqua state,
`g3d-termd` socket/binary drift, `data.sock` + `g3d-desk` persistence,
standing Linux user units, and practice status (`--json`, `--strict`). On
macOS, `agent doctor termd-service <install|remove|status> --ns <agents|default>`
manages `com.rmuxai.termd-<ns>.plist` in `~/Library/LaunchAgents` (refusing
to overwrite a live ad-hoc daemon or boot out an active LaunchAgent without
`--force`).

A host you run but wouldn't let into the others, such as a public server, is made one-way,
on the hub:

```bash
agent bus trust web.pub.json --one-way   # when you add it (the hub's bus started once), or later:
agent bus one-way web on                 # applied live; agent bus status lists it
agent bus one-way web off
```

The other hosts still attach to it, spawn, send, read logs and see it in `agent fleet`. It
can't call any host, open terminals or data channels on one, read their events, or offer
itself as the fleet's task store, index or practice source. So an agent there can't message
the fleet or file tasks, and the host's practice snapshot stops updating. The reconciler's
alerts about it are shown, not sent. It does see which hosts are up. It stays one-way
when you trust it again (a new key) or rename it; untrusting forgets it. Only the hub needs
an `agent-busd` that knows about it.

Dropping a peer, or renaming a host:

```bash
agent bus untrust old-laptop      # removes its bundle and ssh destination, reloads the bus live
                                  # (--no-reload: later, with agent bus restart)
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
links, the `bus ssh` destination), and reloads the running bus live. A plain `trust`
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
command log's `stream` rows and the index's query log is that verified
host (a host reached through the hub is as verified as the hub); the
agent name is what the caller says. Only verified calls are served
(historical store or log entries from earlier releases can still carry
`(host not verified)`). Replies aren't signed in v1. Status events are
hints that `wait` confirms with a real status check. Text from other hosts is stripped of terminal control
sequences; `logs --screen --raw` and `--json` get the other host's cells and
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

