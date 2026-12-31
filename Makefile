.PHONY: all build build-tools read-back check test test-vendor install install-tools macos signing-session arm64 clean lint fmt lint-embed test-embed wt-start wt-clean push-scan disk-sweep test-scripts

# `agent` (the CLI) and `agent-busd` (the Zenoh bus server it starts) live in one Cargo
# workspace at the repository root (`crates/`). These targets name what there is to do and its
# variables; crates/xtask does the work of the ones that are more than a cargo command.

BUILD_DIR = bin
# Build output goes on disk, never in /tmp (RAM on some hosts), and each checkout has its own:
# two checkouts building into one target directory give each other false compile errors.
export CARGO_TARGET_DIR ?= $(if $(wildcard /var/tmp),/var/tmp/$(notdir $(CURDIR))-target,$(CURDIR)/target)
VENDOR_TARGET_DIR ?= $(CARGO_TARGET_DIR)-vendor
export CARGO_BUILD_JOBS ?= 12
CARGO = cargo
# Cargo features of the installed agent. embed is the index's embedder (candle, pure Rust, and
# bge-small from the Hugging Face cache): without it agent index search, serve and embed have
# no semantic list and make no vectors. AGENT_FEATURES= builds without it.
AGENT_FEATURES ?= embed
# Release-built, because it searches whole binaries.
XTASK = $(CARGO) run --quiet --release -p xtask --

all: build

# Release builds. Their binaries name no path into the machine that built them: every source path
# is remapped, and each binary is read back before it is copied (crates/xtask/src/release.rs).
build:
	$(XTASK) build agent --out $(BUILD_DIR) --features "$(AGENT_FEATURES)"

build-tools:
	$(XTASK) build tools --out $(BUILD_DIR)

# The same check on any files: make read-back DIR=<dir> NAMES="<file> ..."
read-back:
	$(XTASK) read-back $(addprefix $(DIR)/,$(NAMES))

# Unified repo check gate: PG socket discovery + pre/post schema sweep, fmt, clippy,
# build agent-busd, workspace tests + doctests, and vendored Zenoh unit tests.
check:
	$(CARGO) run --quiet --locked -p xtask --features pg-sweep -- check

# Build agent-busd (with workspace test feature unification) so tests that need a real bus
# (`agent_bus::installed_busd()`) find `$(CARGO_TARGET_DIR)/debug/agent-busd` (`AGENT_BUSD`
# overrides) without triggering a feature-flip rebuild before `cargo nextest run --workspace`.
# Uses cargo-nextest (honoring `.config/nextest.toml`'s slow-timeout) plus doctests when
# installed, falling back to plain `cargo test --workspace` otherwise, then runs the
# deterministic unit tests inside excluded vendored crates (`test-vendor`).
test:
	$(CARGO) build --workspace --bin agent-busd --tests
	@if command -v cargo-nextest >/dev/null 2>&1; then \
	  $(CARGO) nextest run --workspace && $(CARGO) test --workspace --doc; \
	else \
	  $(CARGO) test --workspace; \
	fi
	$(MAKE) --no-print-directory test-vendor

# Deterministic unit tests inside excluded vendored crates: vendor/zenoh has its own Cargo.lock
# and target dir; vendor/zenoh-link-tls builds from the workspace lock (it is a [patch]).
# unstable: the reload-peers tests call the unstable Session methods agent-busd uses.
test-vendor:
	CARGO_TARGET_DIR=$(VENDOR_TARGET_DIR) $(CARGO) test --manifest-path vendor/zenoh/Cargo.toml --locked --features test,unstable --lib -- network::tests net::tests::regions::interest api::session::tests tests::reload_peers
	$(CARGO) test -p zenoh-link-tls --locked --lib

# Formatting first: it takes a second and needs no build (make fmt fixes it).
lint:
	$(CARGO) fmt --all --check
	$(CARGO) clippy --workspace --all-targets -- -D warnings

fmt:
	$(CARGO) fmt --all

# The index's embedder (cargo feature embed: candle and a model from the Hugging Face cache),
# linted and tested apart so the default build stays lean.
lint-embed:
	$(CARGO) clippy -p agent -p agent-index --features embed --all-targets -- -D warnings

test-embed:
	$(CARGO) test -p agent-index --features embed

# Install `agent` and `agent-busd` over the `agent` this machine runs: the one on PATH, through
# any symlink to the real file, else ~/.local/bin. BINDIR overrides. The binary being replaced is
# kept as <name>.prev (crates/xtask/src/install.rs). On a Mac, run `make macos` first.
INSTALL_FLAGS = --from $(BUILD_DIR) $(if $(BINDIR),--bindir "$(BINDIR)")
install: $(if $(filter Darwin,$(shell uname)),,build)
	$(XTASK) install $(INSTALL_FLAGS)

install-tools: build-tools
	$(XTASK) install --tools $(INSTALL_FLAGS)

# macOS build of `agent` and `agent-busd` with an embedded Info.plist and an Apple-issued
# signature, both under one identifier, which macOS keys the Local Network permission on. Run it
# on a Mac, in a shell of the GUI login session (tools/macsign/README.md; `make signing-session`
# says whether this one is). CODESIGN_IDENTITY defaults to the keychain's first valid identity.
SIGN_FLAGS = $(if $(CODESIGN_IDENTITY),--identity "$(CODESIGN_IDENTITY)")
macos:
	$(XTASK) build macos --out $(BUILD_DIR) --features "$(AGENT_FEATURES)" $(SIGN_FLAGS)

signing-session:
	@$(XTASK) signing-session $(SIGN_FLAGS)

# Static arm64 Linux binaries (the phone image). Needs cargo-zigbuild
# (uv tool install cargo-zigbuild) and the aarch64-unknown-linux-musl target.
ARM64_DIR = $(BUILD_DIR)/linux-arm64
arm64:
	$(XTASK) build arm64 --out $(ARM64_DIR)

clean:
	rm -rf $(BUILD_DIR)

# Worktree lifecycle and outgoing push hygiene scan.
wt-start:
	@$(XTASK) wt start "$(NAME)" $(if $(BASE),"$(BASE)") $(if $(SEED),--seed "$(SEED)")

wt-clean:
	@$(XTASK) wt clean "$(NAME)" $(if $(FORCE),--force)

push-scan:
	$(CARGO) run --quiet -p push-scan -- $(if $(BASE),--base "$(BASE)") $(if $(HEAD),--head "$(HEAD)")

disk-sweep:
	$(CARGO) run --quiet -p disk-sweep -- $(if $(APPLY),--apply)

# The tests of this repository's own tools.
test-scripts:
	$(CARGO) test -p xtask --features pg-sweep
	$(CARGO) test -p push-scan -p disk-sweep -p fleet-deploy
