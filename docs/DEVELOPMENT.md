# Developing rmuxai

Operational notes for people and coding agents changing `rmuxai` itself. For
how to coordinate agents with the tool, read [`CLAUDE.md`](../CLAUDE.md); for
internal design, read [`docs/ARCHITECTURE.md`](ARCHITECTURE.md) and
[`docs/FLEET.md`](FLEET.md).

## Build environment

`rmuxai` builds two binaries from one Cargo workspace at the repository root:
the CLI `agent` (`crates/agent`) and the embedded Zenoh bus server `agent-busd`
(`crates/agent-busd`), which `agent` launches beside itself. The Go `agent` and
`agent-busd` they replaced live in the old gomuxai repository's history (last
Go `agent` commit: `0c2eab5`, `legacy/`).

Keep large or reused build artifacts (`CARGO_TARGET_DIR`) on disk under
`/var/tmp`; leave `TMPDIR` at its default so true temporaries (compiler
intermediates, test scratch) use `/tmp` (`tmpfs` on Linux):

```bash
export CARGO_BUILD_JOBS=12
export CARGO_TARGET_DIR=/var/tmp/agent-rs-target
```

`Makefile` sets these defaults automatically when invoked via `make`.

## Pre-commit verification

Run the full check suite before committing:

```bash
make build                                                 # bin/agent and bin/agent-busd
make lint                                                  # cargo fmt --all --check (make fmt formats), then clippy -D warnings
make test                                                  # builds agent-busd, then cargo test --workspace
```

Tests that need a real bus locate `agent-busd` via
`agent_bus::installed_busd()`: the file `AGENT_BUSD` names, else the workspace
build in the same target profile directory as the test executable
(`target/<profile>/agent-busd`), else `PATH`, else `~/.local/bin/agent-busd`
(skipping if none is found). `make test` builds `agent-busd` first; when
running single-crate bus tests directly, build `cargo build -p agent-busd`
before `cargo test -p <crate>`.

When working on a single crate:

```bash
cargo build -p <crate>
cargo clippy -p <crate> --all-targets -- -D warnings
cargo test -p <crate>
```

- Every CLI command's `short`, task group, and `example` lines are enforced by
  `help_layout` and `help_examples_parse` (`crates/agent/src/cli/commands_test.rs`).
  When adding or changing flags or arguments, update the command's `example` in
  the same commit. Help and usage errors are snapshots in
  `crates/agent/testdata/` (`crates/agent/tests/help_fixtures.rs`): after
  changing them on purpose, run `UPDATE_HELP_FIXTURES=1 cargo test -p agent
  --test help_fixtures` and read the diff. A new command needs a line in
  `testdata/help/paths.txt`.
- Errors should state what failed, what was found, and what to try next; action
  commands must never succeed silently with empty stdout. Wrap causes with
  `anyhow::Context` (`.context("...")`) and print errors with `{:#}` for
  single-line causal chains; use `agent_base::gostd` (`filepath`, `os`,
  `strconv`, `time`) for path cleaning, OS error wording, `%q` quoting, and
  duration formatting.
- Keep code plain and blocking (OS threads where concurrency is needed). Only
  `agent-bus` and `agent-busd` run `tokio`.
- Update [`CLAUDE.md`](../CLAUDE.md), [`README.md`](../README.md),
  [`docs/ARCHITECTURE.md`](ARCHITECTURE.md) (including "Known gaps"),
  [`docs/FLEET.md`](FLEET.md), [`docs/EVENTS.md`](EVENTS.md), and the shared
  skill and spawned-agent briefing (`crates/agent-service/src/service/instructions.rs`)
  whenever behavior they describe changes.

## Local builds, stores, and test isolation

- `make build` writes `./bin/agent` and `./bin/agent-busd`. Because data lives
  beside the executable, `./bin/agent` uses `./bin/.rmuxai/` and does not touch
  `~/.local/bin/.rmuxai/`.
- By default, every `agent` binary on a host talks to the `agents` namespace of
  `g3d-termd`, so terminal names (`rmux-bus` and `agent-<name>`) are shared.
  Never run `agent bus start`, `bus stop`, or `bus run` against the default
  namespace from a scratch build if a real bus is running; pass
  `--termd-ns <scratch>` (or `RMUXAI_TERMD_NS=<scratch>`) when testing manual
  sessions or a scratch bus.
- **Tests never touch the live system.** Automated tests must never touch the
  live `g3d-termd` socket directory, the running bus (its `bus.sock`, port
  `7422`, session `rmux-bus`), `~/.local/bin/.rmuxai`, `~/.claude`, or `~/.gemini`.
  Always use a temp dir (default `std::env::temp_dir()` for small scratch,
  `/var/tmp` where a test needs disk space, same-FS hard links to
  `CARGO_TARGET_DIR`, or a short socket path), a temp `HOME`, a
  private `g3d-termd` namespace and socket dir, and ephemeral loopback ports.
- **`termd` in tests.** Every connection `agent-termd` makes checks at run time
  whether it is inside a Cargo test binary (by executable path:
  `<profile>/deps/<crate>-<hash>`, `agent_termd::paths::is_cargo_test_exe`). In
  one, it refuses unless a private `0700` socket directory was set up, and
  refuses any socket outside it, whatever crate the test lives in. To use
  `g3d-termd` in a test, add
  `agent-termd = { workspace = true, features = ["testing"] }` under
  `[dev-dependencies]`, then hold `agent_termd::testing::require()` (real
  `g3d-termd`, shared private dir per test binary) or `init()` for the whole
  test, or `let srv = agent_termd::testing::setup();` for a private dir of that
  test's own. Change environment variables only through `testing::EnvGuard` (or
  `TestEnv::setup_cli_private()` in `crates/agent/src/cli/testenv.rs`). Child
  `agent` processes started by a test inherit `RMUXAI_TEST_TERMD_DIR` and
  `G3D_TERMD_DIR`. Tests that only need the `Ops` trait use a fake and no
  daemon. Mark doc-tests that touch `termd` `no_run`.

- Three `agent run` tests make the kernel OOM-kill a tiny job inside its own
  memory-limited scope, to prove the limit kills the job and not the runner.
  Each kill is real: systemd logs it and a desktop shows a memory warning. So
  they run only when asked: `AGENT_TEST_OOM=1 cargo test -p agent-fleet -p agent`.
  Run them when you change `agent-fleet/src/run/`.
- A scratch `g3d-termd` you start by hand for a probe (your own `G3D_TERMD_DIR`)
  keeps running after you delete its directory. Stop it first
  (`G3D_TERMD_DIR=<dir> g3d --ns <ns> stop`); `pgrep -a g3d-termd` shows any left.

### Tests on macOS

`cargo test --workspace` runs green on macOS too; what differs there, and how the tests meet it:

- **A fresh link's first exec.** The kernel holds the first exec of a new path to an unsigned
  binary (each test's own hard link of `agent` or `agent-busd`) for a system-policy assessment,
  and a process killed during that hold is refused: it dies of SIGKILL having printed nothing,
  and the test saw exit code -1. The kernel log shows a pair for each, one to one with the
  failures: `ASP: Sleep interrupted: ref N, signal 0x100, pid P` (0x100 is SIGKILL pending),
  then `ASP: Security policy would not allow process: P, …/bin/agent` (read it with
  `/usr/bin/log show --predicate 'process == "kernel" AND eventMessage CONTAINS "ASP"'`; zsh's
  own `log` builtin shadows the command). What sends the SIGKILL is unknown: no test timeout
  kills its child and no memory-pressure kill is logged. So the harnesses exec each fresh link
  once with a no-op first (`agent_base::util::warm_up`, `--version`), retrying only that, only
  when it died of SIGKILL with nothing printed, five times at most; a test's own commands are
  never retried. Each test binary prints its total on stderr as it exits (`warm-up: N retries
  …`). A -1 with the warm-ups in place would mean the kill isn't limited to the first exec.
- **`/var` is `/private/var`.** The agent names files by their resolved paths, so the test
  temp-dir helpers start from `canonicalize(std::env::temp_dir())` (or `canonicalize("/var/tmp")`
  where they hard-link binaries on disk; a no-op on Linux), and they make
  their directories `0700` whatever the umask (macOS's is 022; agent-busd refuses a bus dir
  others can reach).
- **The shell.** A test's termd daemon runs `/bin/bash` and a `termd.toml` of its own
  (`RMUXAI_TEST_TERMD_DIR` set), not the login shell (zsh on macOS reads a message's
  `[from …]` as a bad glob). macOS's `/bin/bash` is 3.2: no fractional `read -t`, and
  `/usr/bin/python3` is a shim that execs Python.app (its argv[0] isn't python3).
- **Timing.** Under load a 50 ms sleep takes about 120 ms (timer coalescing, in every QoS
  class). A test that waits on something counts time, never polls.
- **agent-busd.** The tests take `AGENT_BUSD`, else the workspace build
  (`target/<profile>/agent-busd`), else `PATH`, else `~/.local/bin` (`installed_busd`). The
  workspace build carries no Info.plist; one `make macos` signed is launched disclaimed, which
  the pipe-less launch test allows for.
- **No `/proc`, no systemd, APFS.** Process facts come from `agent_base::util::proc_*`
  (proc_pidinfo, KERN_PROCARGS2, lsof on macOS). Tests of systemd-run, of `/proc`-only paths
  and of non-UTF-8 file names (APFS refuses them) run where they apply.

## Installing over a running fleet

- `make install` locates the `agent` already on `PATH` through any symlink (so
  `.rmuxai/` beside the real file stays the store; default `~/.local/bin`,
  override with `BINDIR=...`), builds if needed on Linux, and installs both
  `agent` and `agent-busd` by copying each to `<BINDIR>/<name>.new` and
  atomically renaming (`mv -f`) into place. Never `cp` directly over
  a live binary: Claude Code invokes `agent hook` on every hook event, and
  atomic rename avoids `ETXTBSY` or executing a half-written file.
- On macOS, run `make macos` first (in a shell inside the Mac's Aqua GUI login
  session so the login keychain is unlocked; see
  [`tools/macsign/README.md`](../tools/macsign/README.md)), then `make install`.
  `make macos` embeds `packaging/macos/Info.plist`
  (`io.github.tikimcfee.rmuxai`) into both `bin/agent` and `bin/agent-busd`
  and signs both with an Apple-issued identity (`CODESIGN_IDENTITY`) under
  `MACOS_IDENTIFIER` so `agent-busd` holds Local Network permission inside
  `g3d-termd`.
- For a static Linux `arm64` build (`aarch64-unknown-linux-musl`), run
  `make arm64`, which writes `bin/linux-arm64/agent` and
  `bin/linux-arm64/agent-busd` with their SHA-256 digests
  (requires `cargo-zigbuild` and the `aarch64-unknown-linux-musl` target).
- After installing, restart the bus (`agent bus restart`, which reuses the
  `rmux-bus` session via `respawn_pane` so a running bus switches to the new
  `agent` binary without losing its GUI security session).
  Running agents keep the `launch.sh` written when they were spawned; if
  spawn-time launch flags changed, respawn, `agent resume`, or `agent revive`
  them to pick up the new launch command, and run `agent skill install` if the
  skill text or hook registration changed.
- External displays consume `agent export --json --follow`,
  `agent transcript <session> --follow`, `agent fleet --json`, and
  `<store>/logs/<name>.log`. Keep their wire shapes (`docs/ARCHITECTURE.md`
  "Export", `docs/FLEET.md`, `docs/EVENTS.md`) and `Config::log_path` stable, or
  coordinate breaking changes across consumers.

## The manager GUI, and changing it live

`manager` (`agent-manager`, Makepad) is a Cargo workspace of its own: `make manager`
builds it, `make manager-test` runs its format check, lints and tests, `make
install-manager` installs it beside `agent`. Its UI is one `script_mod!` block in
`src/main.rs`; state and logic are in `core/`, with the tests.

A UI change can be shown on a running manager without a rebuild, on the machine of the
person who judges it, and committed only once they approve it. `manager/tools/live`
does it (its header has the settings, which name machines and so live outside the repo):

```bash
tools/live setup      # once: a live checkout and a live build on the target, started there as agent-manager-live
tools/live push       # put HEAD on the target's live checkout
tools/live status     # what the target shows that isn't approved
tools/live approve    # make manager-test, push HEAD to the approved branch, install release builds here and there
tools/live reset      # the live checkout back to the approved branch
```

The live build is the manager started with `--hot`: Makepad then watches the source it
was built from and re-applies a `script_mod!` block when its file changes, keeping the
window and the model's state (the manager puts what it sets on widgets back after each
reload). `push` reports which kind a change was: one inside `script_mod!` shows at once;
one that touches Rust is built on the target, and the live window relaunches itself on
the new build: `agent-manager-live` runs the window in a loop, `push` creates a relaunch
file once the build has succeeded, and the window, which polls for it every second,
saves its state and exits with status 75, so the loop starts the new build. A failed
build leaves the old window running (`push` prints cargo's errors and exits 1), and
closing the window by hand ends the loop. A
proposal is a commit ahead of `origin/<branch>`; to reject one, drop it and push again.

With `LIVE_JIT=1` in the live conf, the live window runs under Makepad's JIT instead
(`makepad run`, from the live checkout's source), which patches the running window as
the source changes, Rust and `script_mod!` alike, so a push builds nothing and the
window stays. `setup` then builds the JIT loader for the Makepad commit the manager's
`Cargo.lock` pins (from the target's cargo checkout, offline, into `LIVE_JIT_DIR`,
default `/var/tmp/makepad-jit`; minutes, once per Makepad commit) and writes
`agent-manager-live` (or `LIVE_LAUNCHER`) to run it, its output going to `live.log` in
`LIVE_TARGET`. `push` waits for the JIT's verdict and says which it was:

- applied live (a change to code, Rust in `core/` or `src/`, or the UI): about half a
  second after the checkout, with the page, selections, sorts and splitters as they were;
- not applied because it doesn't compile: it prints the errors and exits 1, and the window
  keeps the previous code;
- restart waiting (a struct's or enum's layout changed, or a Cargo file did): `push`
  relaunches the window in place (`makepad inspect <pid> session relaunch`); the manager
  saves its state as the JIT asks to restart (`can_restart`) and comes back in it.

Makepad's JIT has a bug that shows here: the first patch into a run that started with a
cold JIT cache (after a push changed the code it starts from) often crashes the window,
or leaves it hung, right after it is installed (`relax: POISONED ... segfault at 0x0` in
`live.log`; seen on Linux x86_64 and macOS arm64). `push` watches for it, and the launcher
starts the run again on the new code in the saved state (it kills a hung one first), and
says so; the change still lands, a few seconds later. The JIT loader needs its source under a
path with `/.cargo/git/` in it, which it trusts as cargo's own copy, and the manager's
`Cargo.toml` patches `smallvec` as Makepad's workspace does, so the JIT accepts its
dependency graph on Linux. The JIT window takes 1.5 to 2 GB of memory, against about 200 MB
for the release build.

Every manager keeps its UI state across a restart: the page, each list's order, filters
and selection, the folded sidebar, detail panes, sections and Data hosts, the splitters,
auto refresh, and the window's size and place. It is written once a change has settled
and at close, to `agent-manager/state.json` under `~/Library/Application Support` on
macOS and `$XDG_STATE_HOME` (or `~/.local/state`) elsewhere; `AGENT_MANAGER_STATE=/path`
names another file (the live build uses one in its target dir, apart from the installed
manager's), and a run on a fixture keeps none unless it is set. A file it can't read is
ignored. What is kept is `core/src/saved.rs`: everything is named by text, so a page or
column a build doesn't know is skipped, and a new page is kept once it is in `Page::ALL`.
The installed `agent-manager` is a separate binary that only `approve` replaces. Hot
reload refuses an edit that doesn't parse, or that changes how many `script_mod!` blocks
or `#(...)` placeholders a file has, and keeps the old UI.

## Parallel worktree workers

When splitting `rmuxai` work across multiple coding agents in parallel:

1. Create one git worktree per task (`git worktree add -b work/<slice> ../rmuxai-<slice> main`),
   give each worker its own target directory on disk
   (`CARGO_TARGET_DIR=/var/tmp/agent-rs-target-<slice>`) so parallel `cargo`
   builds do not wait on one lock, and assign disjoint crate or file ownership
   where practical. Common merge hotspots are `CLAUDE.md`,
   `docs/ARCHITECTURE.md`, `Cargo.toml`, `crates/agent/src/cli/mod.rs`,
   `crates/agent-service/src/service/status.rs`, and
   `crates/agent-store/src/sqlite.rs`.
2. Drop a `.claude/settings.local.json` in each worker worktree so workers can
   build, lint, and test without touching the live bus, killing shared
   sessions, or pushing/rebasing shared branches:

   ```json
   {
     "permissions": {
       "allow": [
         "Bash(cargo build:*)", "Bash(cargo check:*)", "Bash(cargo test:*)",
         "Bash(cargo clippy:*)", "Bash(cargo fmt:*)",
         "Bash(make build)", "Bash(make lint)", "Bash(make test)", "Bash(make fmt)",
         "Bash(git status:*)", "Bash(git diff:*)", "Bash(git log:*)", "Bash(git show:*)",
         "Bash(git add:*)", "Bash(git commit:*)",
         "Bash(./bin/agent help:*)", "Bash(./bin/agent version:*)"
       ],
       "deny": [
         "Bash(./bin/agent bus:*)", "Bash(bin/agent bus:*)", "Bash(agent bus:*)",
         "Bash(./bin/agent session kill:*)", "Bash(agent session kill:*)",
         "Bash(g3d kill:*)", "Bash(g3d stop:*)",
         "Bash(git push:*)", "Bash(git merge:*)", "Bash(git rebase:*)", "Bash(git reset --hard:*)"
       ]
     }
   }
   ```

3. Keep `.claude/` and task scratch files uncommitted. Have a single coordinator
   rebase each worker branch onto `main`, re-run `make lint && make test`
   (trait or struct signatures across crates can shift even on a clean rebase),
   and merge with `--ff-only`.

## Public repository hygiene

`rmuxai` is a public repository:

- Never commit real hostnames (use generic examples like `hub`, `laptop`,
  `mac`), usernames, home paths (use `~` or `/home/user`), private LAN IPs
  (use RFC 5737 `192.0.2.x` or `<hub-address>`), email addresses, or Apple
  signing identities / Team IDs in code, tests, docs, or commit messages.
- Never copy real user or agent transcripts into the repo. Test fixtures under
  `crates/agent-transcript/testdata/` must be synthesized from observed
  record shapes with made-up text.
- Before every `git push`, scan the outgoing commit range
  (`git log -p origin/main..HEAD`) for personal hostnames, usernames, home
  paths, and private IPs, and push as a separate step only after a clean scan.
