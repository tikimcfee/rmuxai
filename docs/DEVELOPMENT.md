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

`Makefile` sets these defaults automatically when invoked via `make`. Dev builds
emit `line-tables-only` debuginfo for workspace crates and `debug = 0` for
dependencies (keeping `file:line` backtraces while cutting target size and link
time).

## Pre-commit verification

Run the full check suite before committing:

```bash
make build                                                 # bin/agent and bin/agent-busd
make lint                                                  # cargo fmt --all --check (make fmt formats), then clippy -D warnings
make test                                                  # builds agent-busd, then cargo nextest run --workspace + doctests (fallback: cargo test)
```

Tests that need a real bus locate `agent-busd` via
`agent_bus::installed_busd()`: the file `AGENT_BUSD` names, else the workspace
build in the same target profile directory as the test executable
(`target/<profile>/agent-busd`), else `PATH`, else `~/.local/bin/agent-busd`
(skipping if none is found). `make test` and `make check` build `agent-busd`
with workspace test feature unification
(`cargo build --workspace --bin agent-busd --tests`) before running workspace
tests; when running single-crate bus tests directly, build
`cargo build -p agent-busd` before `cargo test -p <crate>`.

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
- Update [`CLAUDE.md`](../CLAUDE.md) (the core; reference detail goes in
  [`docs/CLI-REFERENCE.md`](CLI-REFERENCE.md) and [`docs/HOSTS.md`](HOSTS.md),
  keeping `CLAUDE.md` near 15 KB), [`README.md`](../README.md),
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
  spawn-time launch flags changed, respawn, `agent resume`, or `agent restart`
  them to pick up the new launch command, and run `agent practice apply` or
  `agent hooks install` if the skill text or hook registration changed.
- External displays consume `control.sock` (`view` / `events_subscribe` /
  `OP_MANAGE`), `agent transcript <session> --follow`,
  `agent fleet --json` / `--flat`, and `<store>/logs/<name>.log`. Keep their
  wire shapes (`docs/ARCHITECTURE.md`, `docs/FLEET.md`, `docs/EVENTS.md`) and
  `Config::log_path` stable, or coordinate breaking changes across consumers.

## One-step recipes

- **Worktree start and clean.** From the main checkout or any worktree, create a
  sibling worktree with a reflink-seeded Cargo target dir matching `Makefile`
  and `rmuxai-check` (`/var/tmp/<repo>-wt-<name>-target`):

  ```bash
  make wt-start NAME=my-task            # [BASE=origin/main] [SEED=<target dir>]
  make wt-clean NAME=my-task            # removes worktree, merged branch, and target dir
  ```

  `wt-start` seeds `/var/tmp/<repo>-wt-<name>-target` from
  `SEED` (default `/var/tmp/<repo>-target`) and
  `<target>-vendor` from `<seed>-vendor` if present (before git writes the
  worktree, so workspace crates rebuild and only third-party deps are reused,
  never stale seed paths), and prints the `cd` and `export CARGO_TARGET_DIR=...`
  lines to paste.
  `wt-clean` refuses dirty worktrees unless `--force` (`FORCE=1`), keeps
  unmerged branches, removes both `-target` and `-target-vendor`, and never
  deletes remote branches (printing the `git push origin --delete` command when
  merged).

- **Full test suite.** From your worktree, run the promoted check (or the
  pure-Rust `xtask check` gate directly via `make check`):

  ```bash
  agent run rmuxai-check
  make check                            # runs `cargo run --quiet --locked -p xtask --features pg-sweep -- check`
  ```

  Do not write throwaway wrapper scripts around `cargo test` or `cargo nextest`;
  `make check` / `xtask check` (and `rmuxai-check`) pick
  `/var/tmp/<worktree-folder>-target` automatically, sweep orphaned Postgres test
  schemas pre/post, and run `fmt`, `clippy` (workspace + `xtask --features pg-sweep`),
  `build-busd` (`cargo build --workspace --bin agent-busd --tests`), `nextest` +
  doctests + `xtask --features pg-sweep` tests, and vendored Zenoh unit tests. To update and pin a check on the store host and
  sync it to other hosts:

  ```bash
  agent task config checks set rmuxai rmuxai-check --pin --promote <file> --force
  agent run --promote --from-store rmuxai --force
  ```

- **Portable Linux `x86_64` release guard & rebuild harness.** `xtask build`
  (`agent` / `tools` on Linux `x86_64`) automatically overrides host linkers
  with `ld.lld` when available on `PATH` (`-C linker=clang -C link-arg=--ld-path=<ld.lld>`,
  or `-C link-arg=-fuse-ld=lld` on gcc-only hosts) and `xtask read-back`
  verifies both zero machine-path leaks and zero `GNU_PROPERTY_X86_ISA_1_NEEDED`
  bits above `x86-64-v2`. To measure rebuild timings and verify Cargo freshness
  / `.rmeta` parity contracts in an isolated `HEAD` clone outside the checkout:

  ```bash
  cargo run --quiet --locked -p xtask -- bench-rebuild --slice core --runs 3
  cargo run --quiet --locked -p xtask -- bench-rebuild --slice bus --runs 2
  ```

- **Outgoing push scan.** Before pushing any branch, run:

  ```bash
  make push-scan                        # or: push-scan [--base <ref>] [--builtin-only]
  ```

  Scans added diff lines per commit (including binary files), commit messages,
  and added/renamed/copied file paths against built-in patterns (home paths
  other than `/home/user`, emails other than `noreply@...`, private key headers)
  plus your private regex file at `$PUSH_SCAN_PATTERNS` or
  `~/.config/push-scan/patterns.txt` (see
  [`docs/push-scan-patterns.example.txt`](push-scan-patterns.example.txt);
  missing or empty file exits 2 unless `--builtin-only` is passed). Usable from
  any git repository. Run `make test-scripts` to test the repository's own tools (`xtask`, `push-scan`, `disk-sweep`, `fleet-deploy`).

- **Disk sweeper (`disk-sweep`).** Dry-run by default (`make disk-sweep`; pass
  `APPLY=1` or `--apply` to delete). Sweeps four fail-closed phases across
  `$DISK_SWEEP_DEV` (default `$HOME/dev`) and `$DISK_SWEEP_VT` (default
  `/var/tmp`): merged clean linked worktrees, orphan `*-target` / `*-target-*`
  build directories (honoring `.sweep-keep`), stale test scratch, and **Cargo
  target-GC** (`--target-age-days <N>` / `TARGET_AGE_DAYS`, default `7`; disable
  with `--no-target-gc`, opt out per target with `.sweep-no-gc`). Target-GC
  acquires non-blocking `flock(LOCK_EX | LOCK_NB)` on existing `T/.cargo-lock`,
  `P/.cargo-lock`, `P/.cargo-build-lock`, and `P/.cargo-artifact-lock` files
  without creating lock files, failing closed (`no cargo lock file`) when none
  exist for a profile (dropping dry-run probes immediately before scanning and
  holding descriptors across the `--apply` unlink pass). On classic
  `.fingerprint/` layouts it runs **Rule A** (`incremental/` caches older than
  `target_age_days`), **Rule B1** (old-`rustc` `.fingerprint/` units strictly
  older than the profile's latest `rustc` and older than `target_age_days`, plus
  correlated `deps/`, `build/`, and `examples/` entries), and **Rule C**
  (orphaned `-<16-hex>` regular files in `deps/` and directories in `build/`
  older than `target_age_days`). On Cargo >= 1.99 new build-dir layouts
  (`build/` or `incremental/` + a profile Cargo lock file, without
  `.fingerprint/`), it runs **Rule A** (`incremental/` > `target_age_days`) only
  and explicitly reports the layout (including a `keep` line when nothing is
  stale).

- **Fleet deployment (`fleet-deploy`).** Build and install the standalone
  workspace helper tools (`push-scan`, `disk-sweep`, and `fleet-deploy`) with
  `make build-tools` or `make install-tools`. `fleet-deploy` reads an explicit
  TOML inventory (default `~/.config/fleet-deploy/endpoints.toml`; run
  `fleet-deploy init` or inspect
  [`docs/fleet-deploy.example.toml`](fleet-deploy.example.toml)), checks live
  endpoint drift (`fleet-deploy status`), previews deduplicated builds and
  actions (`fleet-deploy plan` / `fleet-deploy push`, dry-run by default), and
  applies verified atomic installs (`fleet-deploy push --apply`). For
  root-owned absolute `bin_dir` paths (such as `/usr/local/bin`), `push`
  bindings support optional `use_sudo = true` (requiring an absolute `bin_dir`
  and permission modes `<= 0777`; stages and SHA-256-verifies payloads in a
  private temp dir before invoking `sudo -n install`, `.prev` backup, and
  atomic `sudo -n mv -f`).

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
