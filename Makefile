.PHONY: all build test install macos arm64 clean lint fmt manager manager-test install-manager lint-embed test-embed

# `agent` is the Rust CLI: one Cargo workspace at the repository root (crates/, binary
# `agent`). The bus server it starts, `agent-busd`, is not built here yet: until the Rust bus
# server lands as a crate of this workspace, a host keeps the `agent-busd` it has installed
# beside `agent` (built from the old gomuxai repository), and `make install` leaves it alone.

BUILD_DIR = bin
# Build output goes on disk, never in /tmp (RAM on some hosts), and each checkout has its own:
# two checkouts building into one target directory give each other false compile errors.
export CARGO_TARGET_DIR ?= $(if $(wildcard /var/tmp),/var/tmp/$(notdir $(CURDIR))-target,$(CURDIR)/target)
export CARGO_BUILD_JOBS ?= 12
CARGO = cargo
# Cargo features of the installed agent. embed is the index's embedder (candle, pure Rust, and
# bge-small from the Hugging Face cache): without it agent index search, serve and embed have
# no semantic list and make no vectors. AGENT_FEATURES= builds without it.
AGENT_FEATURES ?= embed

all: build

build:
	@mkdir -p $(BUILD_DIR)
	$(CARGO) build --release -p agent $(if $(AGENT_FEATURES),--features $(AGENT_FEATURES))
	cp $(CARGO_TARGET_DIR)/release/agent $(BUILD_DIR)/agent
	@echo "Built $(BUILD_DIR)/agent"

# The tests that need a real bus use an agent-busd installed on this machine (AGENT_BUSD names
# one; else the first on PATH, else ~/.local/bin/agent-busd) and skip when there is none.
test:
	$(CARGO) test --workspace

lint:
	$(CARGO) clippy --workspace --all-targets -- -D warnings

fmt:
	$(CARGO) fmt --all

# The index's embedder (cargo feature embed: candle and a model from the Hugging Face cache),
# linted and tested apart so the default build stays lean.
lint-embed:
	$(CARGO) clippy -p agent -p agent-index --features embed --all-targets -- -D warnings

test-embed:
	$(CARGO) test -p agent-index --features embed

# Install over the agent this machine runs: the one on PATH, through any symlink to the real
# file (its store, .gomuxai/, lives beside the real file, so a second install location would
# also be a second, empty store), else ~/.local/bin. BINDIR overrides. The binary is copied
# beside its target, then renamed over it: the hooks run `agent` on every event, and a rename
# never shows them a half-written file. On a Mac, run `make macos` first (signing).
BINDIR ?= $(patsubst %/,%,$(or $(dir $(realpath $(shell command -v agent 2>/dev/null))),$(HOME)/.local/bin/))
install:
	@[ "$$(uname)" != Darwin ] || [ -x $(BUILD_DIR)/agent ] || { echo "on a Mac, run make macos first: it builds and signs $(BUILD_DIR)/agent"; exit 1; }
	@[ "$$(uname)" = Darwin ] || $(MAKE) --no-print-directory build
	@mkdir -p $(BINDIR)
	@cp $(BUILD_DIR)/agent $(BINDIR)/agent.new && mv -f $(BINDIR)/agent.new $(BINDIR)/agent
	@echo "Installed $(BINDIR)/agent (the store: $(BINDIR)/.gomuxai)"
	@[ -x $(BINDIR)/agent-busd ] && echo "Left $(BINDIR)/agent-busd as it was: the bus keeps running on it" \
		|| echo "No $(BINDIR)/agent-busd here: agent bus needs one beside agent (built from the old gomuxai repository, until the Rust bus server lands)"

# The manager GUI (manager/, Makepad). It is a workspace of its own with its own target
# directory, built and installed apart from `agent`: it needs a desktop's libraries (Wayland or
# X11, EGL/GL or Vulkan, ALSA and PulseAudio headers on Linux), which a host that only runs
# agents may not have. It is installed beside `agent`, the binary it runs for everything.
# Makepad reads its fonts from the source cargo fetched (~/.cargo/git/checkouts/makepad-*), so
# build it on the machine that runs it, and keep that checkout.
MANAGER_TARGET_DIR ?= $(if $(wildcard /var/tmp),/var/tmp/$(notdir $(CURDIR))-manager-target,$(CURDIR)/manager/target)
manager:
	@mkdir -p $(BUILD_DIR)
	cd manager && CARGO_TARGET_DIR=$(MANAGER_TARGET_DIR) $(CARGO) build --release
	cp $(MANAGER_TARGET_DIR)/release/agent-manager $(BUILD_DIR)/agent-manager
	@echo "Built $(BUILD_DIR)/agent-manager"

manager-test:
	cd manager && CARGO_TARGET_DIR=$(MANAGER_TARGET_DIR) $(CARGO) fmt --all --check
	cd manager && CARGO_TARGET_DIR=$(MANAGER_TARGET_DIR) $(CARGO) clippy --workspace --all-targets -- -D warnings
	cd manager && CARGO_TARGET_DIR=$(MANAGER_TARGET_DIR) $(CARGO) test --workspace

install-manager: manager
	@mkdir -p $(BINDIR)
	@cp $(BUILD_DIR)/agent-manager $(BINDIR)/agent-manager.new && mv -f $(BINDIR)/agent-manager.new $(BINDIR)/agent-manager
	@echo "Installed $(BINDIR)/agent-manager (it runs $(BINDIR)/agent)"

# macOS build of `agent` with an embedded Info.plist (__TEXT,__info_plist) and an Apple-issued
# signature. The process that dials the LAN is agent-busd, and it is the one that needs both
# to hold its own Local Network permission (ad hoc signatures don't keep the grant); the
# agent-busd already installed on the Mac has them and is left as it is. `agent` is signed the
# same way under the same bundle identifier, which macOS keys the grant on. Run it on a Mac,
# in a shell of the GUI login session (tools/macsign/README.md). CODESIGN_IDENTITY defaults to
# the first valid identity in the keychain.
MACOS_INFO_PLIST = $(CURDIR)/packaging/macos/Info.plist
MACOS_IDENTIFIER = io.github.tikimcfee.gomuxai
CODESIGN_IDENTITY ?=

macos:
	@[ "$$(uname)" = Darwin ] || { echo "make macos runs on a Mac (it needs the system linker and codesign)"; exit 1; }
	@mkdir -p $(BUILD_DIR)
	$(CARGO) rustc --release -p agent --bin agent -- -C link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$(MACOS_INFO_PLIST)
	cp $(CARGO_TARGET_DIR)/release/agent $(BUILD_DIR)/agent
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
	codesign --force --options runtime --identifier $(MACOS_IDENTIFIER) --sign "$$id" $(BUILD_DIR)/agent || { \
		echo "make macos: codesign failed on agent with identity $$id (its error is above)."; \
		session=$$(launchctl managername 2>/dev/null); \
		if [ "$$session" != Aqua ]; then \
			echo "This shell isn't in the Mac's GUI login session (launchctl managername: $$session), and only there is the login keychain unlocked."; \
			echo "Over ssh, or in a daemon started over ssh, codesign can't use the key (errSecInternalComponent). Build in a terminal on the Mac,"; \
			echo "or in a g3d-termd daemon started from one or by a LaunchAgent (tools/macsign/README.md)."; \
		fi; \
		exit 1; }; \
	codesign --verify --strict $(BUILD_DIR)/agent || exit 1; \
	codesign -dv $(BUILD_DIR)/agent 2>&1 | grep -E '^(Identifier|TeamIdentifier|Info.plist)'
	@echo "Built and signed $(BUILD_DIR)/agent"

# A static arm64 Linux binary (the phone image). Needs cargo-zigbuild
# (uv tool install cargo-zigbuild) and the aarch64-unknown-linux-musl target.
ARM64_DIR = $(BUILD_DIR)/linux-arm64
# uv puts zig inside the tool's own environment, where cargo-zigbuild doesn't look.
export CARGO_ZIGBUILD_ZIG_PATH ?= $(shell command -v zig 2>/dev/null || find $(HOME)/.local/share/uv/tools/cargo-zigbuild -type f -name zig 2>/dev/null | head -1)
arm64:
	@mkdir -p $(ARM64_DIR)
	$(CARGO) zigbuild --release -p agent --target aarch64-unknown-linux-musl
	cp $(CARGO_TARGET_DIR)/aarch64-unknown-linux-musl/release/agent $(ARM64_DIR)/agent
	@file $(ARM64_DIR)/agent
	@cd $(ARM64_DIR) && sha256sum agent

clean:
	rm -rf $(BUILD_DIR)
