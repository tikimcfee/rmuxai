.PHONY: all build build-tools test test-vendor install install-tools macos arm64 clean lint fmt lint-embed test-embed wt-start wt-clean push-scan disk-sweep test-scripts

# `agent` (the CLI) and `agent-busd` (the Zenoh bus server it starts) live in one Cargo
# workspace at the repository root (`crates/`).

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
comma := ,
empty :=
space := $(empty) $(empty)
AGENT_FEATURE_FLAGS = $(if $(AGENT_FEATURES),--features $(subst $(space),$(comma),$(addprefix agent/,$(subst $(comma),$(space),$(AGENT_FEATURES)))))

all: build

build:
	@mkdir -p $(BUILD_DIR)
	$(CARGO) build --release -p agent -p agent-busd $(AGENT_FEATURE_FLAGS)
	cp $(CARGO_TARGET_DIR)/release/agent $(BUILD_DIR)/agent
	cp $(CARGO_TARGET_DIR)/release/agent-busd $(BUILD_DIR)/agent-busd
	@echo "Built $(BUILD_DIR)/agent and $(BUILD_DIR)/agent-busd"

build-tools:
	@mkdir -p $(BUILD_DIR)
	$(CARGO) build --release -p push-scan -p disk-sweep -p fleet-deploy
	cp $(CARGO_TARGET_DIR)/release/push-scan $(BUILD_DIR)/push-scan
	cp $(CARGO_TARGET_DIR)/release/disk-sweep $(BUILD_DIR)/disk-sweep
	cp $(CARGO_TARGET_DIR)/release/fleet-deploy $(BUILD_DIR)/fleet-deploy
	@echo "Built $(BUILD_DIR)/push-scan, $(BUILD_DIR)/disk-sweep, and $(BUILD_DIR)/fleet-deploy"

# Build agent-busd first so the tests that need a real bus (`agent_bus::installed_busd()`)
# find the workspace build in `$(CARGO_TARGET_DIR)/debug/agent-busd` (`AGENT_BUSD` overrides).
# Uses cargo-nextest (honoring `.config/nextest.toml`'s slow-timeout) plus doctests when
# installed, falling back to plain `cargo test --workspace` otherwise, then runs the
# deterministic unit tests inside excluded vendored crates (`test-vendor`).
test:
	$(CARGO) build -p agent-busd
	@if command -v cargo-nextest >/dev/null 2>&1; then \
	  $(CARGO) nextest run --workspace && $(CARGO) test --workspace --doc; \
	else \
	  $(CARGO) test --workspace; \
	fi
	$(MAKE) --no-print-directory test-vendor

# Deterministic unit tests inside excluded vendored crates (own Cargo.lock and target dir).
test-vendor:
	CARGO_TARGET_DIR=$(VENDOR_TARGET_DIR) $(CARGO) test --manifest-path vendor/zenoh/Cargo.toml --locked --features test --lib network::tests
	CARGO_TARGET_DIR=$(VENDOR_TARGET_DIR) $(CARGO) test --manifest-path vendor/zenoh/Cargo.toml --locked --features test --lib net::tests::regions::interest
	CARGO_TARGET_DIR=$(VENDOR_TARGET_DIR) $(CARGO) test --manifest-path vendor/zenoh/Cargo.toml --locked --features test --lib api::session::tests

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
# any symlink to the real file (its store, .rmuxai/, lives beside the real file, so a second
# install location would also be a second, empty store), else ~/.local/bin. BINDIR overrides.
# Each binary is copied beside its target, then renamed over it: the hooks run `agent` on every
# event, and a rename never shows them a half-written file. On a Mac, run `make macos` first.
# The binary being replaced is kept as <name>.prev, one copy only, overwritten by each install
# that changes it (installing the same binary again keeps the older .prev).
BINDIR ?= $(patsubst %/,%,$(or $(dir $(realpath $(shell command -v agent 2>/dev/null))),$(HOME)/.local/bin/))
install:
	@[ "$$(uname)" != Darwin ] || { [ -x $(BUILD_DIR)/agent ] && [ -x $(BUILD_DIR)/agent-busd ]; } || { echo "on a Mac, run make macos first: it builds and signs $(BUILD_DIR)/agent and $(BUILD_DIR)/agent-busd"; exit 1; }
	@[ "$$(uname)" = Darwin ] || $(MAKE) --no-print-directory build
	@mkdir -p $(BINDIR)
	@for b in agent agent-busd; do \
	  if [ -f $(BINDIR)/$$b ] && ! cmp -s $(BUILD_DIR)/$$b $(BINDIR)/$$b; then \
	    cp -p $(BINDIR)/$$b $(BINDIR)/$$b.prev.new && mv -f $(BINDIR)/$$b.prev.new $(BINDIR)/$$b.prev; fi; \
	  cp $(BUILD_DIR)/$$b $(BINDIR)/$$b.new && mv -f $(BINDIR)/$$b.new $(BINDIR)/$$b || exit 1; \
	done
	@echo "Installed $(BINDIR)/agent and $(BINDIR)/agent-busd (the store: $(BINDIR)/.rmuxai; the binaries they replaced: agent.prev, agent-busd.prev)"

install-tools: build-tools
	@mkdir -p $(BINDIR)
	@for b in push-scan disk-sweep fleet-deploy; do \
	  cp $(BUILD_DIR)/$$b $(BINDIR)/$$b.new && mv -f $(BINDIR)/$$b.new $(BINDIR)/$$b || exit 1; \
	done
	@echo "Installed $(BINDIR)/push-scan, $(BINDIR)/disk-sweep, and $(BINDIR)/fleet-deploy"

# macOS build of `agent` and `agent-busd` with an embedded Info.plist (__TEXT,__info_plist) and
# an Apple-issued signature. The process that dials the LAN is agent-busd, and it needs both to
# hold its own Local Network permission (ad hoc signatures don't keep the grant); both binaries
# are signed the same way under $(MACOS_IDENTIFIER), which macOS keys the grant on. Run it on a
# Mac, in a shell of the GUI login session (tools/macsign/README.md). CODESIGN_IDENTITY defaults
# to the first valid identity in the keychain.
MACOS_INFO_PLIST = $(CURDIR)/packaging/macos/Info.plist
MACOS_IDENTIFIER = io.github.tikimcfee.rmuxai
CODESIGN_IDENTITY ?=

macos:
	@[ "$$(uname)" = Darwin ] || { echo "make macos runs on a Mac (it needs the system linker and codesign)"; exit 1; }
	@mkdir -p $(BUILD_DIR)
	$(CARGO) rustc --release -p agent --bin agent -- -C link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$(MACOS_INFO_PLIST)
	$(CARGO) rustc --release -p agent-busd --bin agent-busd -- -C link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$(MACOS_INFO_PLIST)
	cp $(CARGO_TARGET_DIR)/release/agent $(BUILD_DIR)/agent
	cp $(CARGO_TARGET_DIR)/release/agent-busd $(BUILD_DIR)/agent-busd
	@# Only numbered lines are identities: with none valid, find-identity -v prints
	@# "0 valid identities found". Without -v it also lists invalid ones, with the reason
	@# (an expired certificate: CSSMERR_TP_CERT_EXPIRED).
	@id="$(CODESIGN_IDENTITY)"; \
	[ -n "$$id" ] || id=$$(security find-identity -v -p codesigning | awk '/^ *[0-9]+\)/{print $$2; exit}'); \
	if [ -z "$$id" ]; then \
		invalid=$$(security find-identity -p codesigning | grep -E '^ *[0-9]+\)' | sed -E 's/^ *[0-9]+\) [0-9A-F]+ //'); \
		if echo "$$invalid" | grep -q CERT_EXPIRED; then \
			echo "make macos: the code-signing certificate has expired:"; echo "$$invalid" | sed 's/^/  /'; \
			echo "Renew it in Xcode (Settings > Accounts > your team > Manage Certificates > + > Apple Development), then run make macos again."; \
		elif [ -n "$$invalid" ]; then \
			echo "make macos: no valid code-signing identity; the keychain has these, which aren't:"; echo "$$invalid" | sed 's/^/  /'; \
			echo "Fix or replace the certificate (Xcode > Settings > Accounts > Manage Certificates), or set CODESIGN_IDENTITY."; \
		else \
			echo "make macos: no code-signing identity in the keychain: create an Apple Development certificate in Xcode (Settings > Accounts), or set CODESIGN_IDENTITY."; \
		fi; \
		exit 1; \
	fi; \
	for bin in $(BUILD_DIR)/agent $(BUILD_DIR)/agent-busd; do \
		codesign --force --options runtime --identifier $(MACOS_IDENTIFIER) --sign "$$id" "$$bin" || { \
			echo "make macos: codesign failed on $$bin with identity $$id (its error is above)."; \
			session=$$(launchctl managername 2>/dev/null); \
			if [ "$$session" != Aqua ]; then \
				echo "This shell isn't in the Mac's GUI login session (launchctl managername: $$session), and only there is the login keychain unlocked."; \
				echo "Over ssh, or in a daemon started over ssh, codesign can't use the key (errSecInternalComponent). Build in a terminal on the Mac,"; \
				echo "or in a g3d-termd daemon started from one or by a LaunchAgent (tools/macsign/README.md)."; \
			fi; \
			exit 1; }; \
		codesign --verify --strict "$$bin" || exit 1; \
		codesign -dv "$$bin" 2>&1 | grep -E '^(Identifier|TeamIdentifier|Info.plist)'; \
	done
	@echo "Built and signed $(BUILD_DIR)/agent and $(BUILD_DIR)/agent-busd"

# Static arm64 Linux binaries (the phone image). Needs cargo-zigbuild
# (uv tool install cargo-zigbuild) and the aarch64-unknown-linux-musl target.
ARM64_DIR = $(BUILD_DIR)/linux-arm64
# uv puts zig inside the tool's own environment, where cargo-zigbuild doesn't look.
export CARGO_ZIGBUILD_ZIG_PATH ?= $(shell command -v zig 2>/dev/null || find $(HOME)/.local/share/uv/tools/cargo-zigbuild -type f -name zig 2>/dev/null | head -1)
arm64:
	@mkdir -p $(ARM64_DIR)
	$(CARGO) zigbuild --release -p agent -p agent-busd --target aarch64-unknown-linux-musl
	cp $(CARGO_TARGET_DIR)/aarch64-unknown-linux-musl/release/agent $(ARM64_DIR)/agent
	cp $(CARGO_TARGET_DIR)/aarch64-unknown-linux-musl/release/agent-busd $(ARM64_DIR)/agent-busd
	@file $(ARM64_DIR)/agent $(ARM64_DIR)/agent-busd
	@cd $(ARM64_DIR) && sha256sum agent agent-busd

clean:
	rm -rf $(BUILD_DIR)

# Worktree lifecycle, outgoing push hygiene scan, and script tests.
wt-start:
	@[ -n "$(NAME)" ] || { echo "usage: make wt-start NAME=<name> [BASE=origin/main]" >&2; exit 2; }
	./scripts/wt.sh start "$(NAME)" $(if $(BASE),"$(BASE)")

wt-clean:
	@[ -n "$(NAME)" ] || { echo "usage: make wt-clean NAME=<name> [FORCE=1]" >&2; exit 2; }
	./scripts/wt.sh clean "$(NAME)" $(if $(FORCE),--force)

push-scan:
	$(CARGO) run --quiet -p push-scan -- $(if $(BASE),--base "$(BASE)") $(if $(HEAD),--head "$(HEAD)")

disk-sweep:
	$(CARGO) run --quiet -p disk-sweep -- $(if $(APPLY),--apply)

test-scripts:
	$(CARGO) test -p push-scan -p disk-sweep
	./scripts/test-wt.sh
	./scripts/test-push-scan.sh
