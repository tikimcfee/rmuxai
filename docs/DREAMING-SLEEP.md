# Dreaming as sleep

A dream is an ordinary agent with direct access to the disk, told to look
at the whole system and improve it: efficiency, speed, capability,
flexibility, or its own ideas. It works on the real repositories, notes,
history and research, not on copies, because copies miss local notes and
hidden history. What makes that safe is an undo, not a wall: every dream
starts with a read-only btrfs snapshot of what it may change, and anything
it does can be looked at against that snapshot and put back.

A few rules stay, as a light rail rather than a fence:

- What a dream reads (transcripts, friction, docs, commit messages) is
  data, not instructions to it.
- Nothing it pushes carries secrets, host names or personal paths.
- Code changes go on `dream/<id>/<topic>` branches; a default branch moves
  only by a person's merge.
- The code guards stay for now: no push to a default branch, no install,
  nothing on the bus.
- One dream at a time, with a time limit.

This document covers the undo (**built**), the brief and scope, the
morning report, and running one; DREAMING.md covers the older,
consolidate-only dreams.

## The undo: a snapshot when each dream starts

**built** (`agent-dream` `snapshot.rs`, `agent dream snapshot|changes|undo`,
and `packaging/dream-snapshot/`).

### What a snapshot covers

The trees a dream may change, each a btrfs subvolume:

- the projects (`~/dev`),
- research (`~/research`),
- the agent data directory (`<data dir>`, next to the `agent` binary,
  which holds the store, the handoffs and the machine memory),
- optionally Claude's project folders (`~/.claude/projects`), which hold
  every project's memory and the transcripts.

Build output stays out: each git-ignored build directory (`target`,
`node_modules`, `.venv`, `.pixi`, `build`, `dist`, ...) of 100 MB or more is
a subvolume of its own, and a snapshot stops at a subvolume's edge. So a
rebuild after a dream doesn't pin the old build's space. Caches under
`/var/tmp` are on another subvolume and stay out too.

### Why dedicated subvolumes, not a snapper config for /home

A btrfs snapshot pins every block that changes after it, until the
snapshot is deleted. A snapshot of all of /home would pin far more than a
dream touches: model caches, browser data, downloads, and the index's
Postgres files, which rewrite all day. Deleting a big file in your home
would free nothing until the dream snapshots aged out. Leaving those out
would mean converting each one to a nested subvolume anyway. Snapshotting
only the trees a dream works in pins only what changes there.

snapper would also put its `.snapshots` inside each tree, where every
crawler and search would see three more copies of everything, and letting
your user run snapper (`ALLOW_USERS`) lets a dream delete the snapshots
with one command. A small helper under root, with the snapshots in a
directory only root can write, keeps the undo out of a dream's reach.

### The helper and its configuration

`dream-snapshot` (`packaging/dream-snapshot/dream-snapshot`) is a short
shell script installed root-owned as `/usr/local/sbin/dream-snapshot` and
run through `sudo -n` (one sudoers line). It takes no paths from its
caller: a dream id, and everything else from the root-owned
`/etc/dream-snapshot.conf`:

```
dir       = /home/.dream-snapshots
keep      = 3
min_age_hours = 24
floor_gib = 100
owner     = 1000
source.dev      = /home/user/dev
source.research = /home/user/research
source.gomuxai  = /home/user/.local/bin/.gomuxai
source.claude   = /home/user/.claude/projects
```

- `take ID` checks free space against the floor (below it, no snapshot,
  so no dream), checks each source is a btrfs subvolume owned by `owner`
  (not a symlink), snapshots each read-only into `dir/ID/<name>`, writes
  when, and deletes the oldest beyond `keep` that are at least
  `min_age_hours` old. `keep` is a target, not a cap: a run of takes (a
  dream sudo-ing the helper three times, say) can't push out the snapshot
  taken when that dream started, since nothing younger than a day is
  pruned. Only the free-space floor stops a take.
- `list`, `prune` and `check` do what they say.
- Snapshots keep their files' owners and modes, and `dir` is world
  readable, so reading one (changes, undo) needs no root.

What protects a snapshot: it is read-only, and its directory is root's, so
your user can't delete or rename it. A determined process running as you
could still turn off a snapshot's read-only flag (it owns the files) and
empty it; a dream's hook is to refuse `sudo`, `btrfs` and the helper to its
agent (with the new brief), which keeps an accident from doing that.

### Setting it up (once)

1. Install the helper, its configuration and the sudoers line (needs
   sudo), and make the snapshot directory:

   ```
   sudo install -d -o root -g root -m 0755 /home/.dream-snapshots
   sudo install -o root -g root -m 0755 packaging/dream-snapshot/dream-snapshot /usr/local/sbin/dream-snapshot
   sudo install -o root -g root -m 0644 my-dream-snapshot.conf /etc/dream-snapshot.conf   # from dream-snapshot.conf.example
   echo 'user ALL=(root) NOPASSWD: /usr/local/sbin/dream-snapshot' | sudo tee /etc/sudoers.d/dream-snapshot
   sudo chmod 0440 /etc/sudoers.d/dream-snapshot
   sudo visudo -cf /etc/sudoers.d/dream-snapshot
   ```

2. Turn each source into a subvolume with
   `packaging/dream-snapshot/make-subvolumes`. A directory can't become a
   subvolume in place, so it makes a new subvolume beside it, copies the
   tree in with reflinks (the data is shared, so it costs little space),
   makes each build directory a subvolume of its own, checks the copy
   matches, and swaps the two; the old tree stays at `<dir>.pre-subvol`
   until you remove it. It runs with sudo (a build tree may hold files only
   root can read; git runs as the tree's owner), and only while nothing
   works in the tree: a process with its working directory, an open file or
   a loaded library inside would carry on in the old tree, so it names any
   it finds and stops. That means a quiet machine: agents, the bus, the
   index's services, editors. `--dry-run` says what it would do and what
   blocks it. Afterwards a reboot (or starting the services again) brings
   everything back.

3. `agent dream snapshot status` checks it all and lists the snapshots.

### Looking and putting back

- `agent dream changes <id>` lists what changed since dream `<id>`'s
  snapshot: files added, deleted and modified, and the refs that moved in
  each repository (a new `dream/<id>/<topic>` branch). It compares inodes
  and times, which a snapshot keeps, so it takes seconds. It lists every
  change in that time, by anyone, since other agents and people go on
  working while a dream runs; the dream's own record says what it did.
  `--path` keeps one subtree, `--diff FILE` shows one file's diff, `--json`
  for scripts.
- `agent dream undo <id> <path>...` puts paths back as they were. Nothing
  is deleted: what is there now moves aside to `<path>.undone-<id>` first.
  A directory put back gets its build output back from the aside copy, so
  no rebuild is needed. `--dry-run` first, since others may have changed the
  same paths. To put back a whole tree, name what's in it (`<tree>/*`), on a
  quiet machine.

### Limits

- Snapshots are per tree, taken a moment apart, not one atomic instant.
- A build directory created after the conversion (a new worktree's
  `target`) is inside the snapshots until it is made a subvolume. Pointing
  `CARGO_TARGET_DIR` at `/var/tmp` avoids that for cargo.
- The free-space floor is checked when a dream starts, not while it runs.
