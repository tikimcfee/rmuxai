.PHONY: all build build-tools release-env read-back test-read-back test test-vendor install install-tools macos arm64 clean lint fmt lint-embed test-embed wt-start wt-clean push-scan disk-sweep test-scripts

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

# A release binary names no path into the machine that built it. The panic locations of
# registry and git dependencies are absolute paths, so one installed `agent` held the build
# user's home directory 1143 times and one `agent-busd` 803 (measured 2026-12-21; none of them
# a path this code reads, all of them where a dependency's source file was). Every release
# build here (build, build-tools, macos, arm64) remaps the home directory, cargo's home, this
# checkout and the target directory with --remap-path-prefix, and the toolchain's own sources
# to the name its prebuilt standard library already gives them (/rustc/<commit hash>; the
# release, for a toolchain built without one). The flags go in as a --config: cargo joins
# `target.*.rustflags` with a host's own (a `build.rustflags` beside one is dropped whole),
# while RUSTFLAGS in the environment would replace them, so it is unset for these builds
# (release-env says so when it was set). Debug and test builds are left alone.
#
# Then each binary is read back, and the target stops before copying one it cannot read or one
# that still names where a source file sits on this machine: cargo's registry/ and git/, this
# checkout's crates/ and vendor/, the target directory, the toolchain's library/. It looks for
# those and not for the bare home directory, because a short one is in every binary: built as
# root, `agent` holds "/root" in its own `cli/root.rs` (five lines of it, measured 2026-12-21).
#
# rustc is the one on PATH, as cargo finds it. These are read when a release target runs, not
# when the Makefile is parsed.
CARGO_HOME_DIR := $(or $(CARGO_HOME),$(HOME)/.cargo)
RUST_SRC = $(wildcard $(shell rustc --print sysroot 2>/dev/null)/lib/rustlib/src/rust)
RUST_ID = $(shell rustc -vV 2>/dev/null | sed -n -e 's/^commit-hash: //p' -e 's/^release: //p' | grep -v '^unknown$$' | head -1)
# rustc applies the last prefix that matches, so the widest path comes first.
REMAP_FLAGS = "--remap-path-prefix=$(HOME)=~", "--remap-path-prefix=$(CARGO_HOME_DIR)=~/.cargo", $(if $(and $(RUST_SRC),$(RUST_ID)),"--remap-path-prefix=$(RUST_SRC)=/rustc/$(RUST_ID)"$(comma) )"--remap-path-prefix=$(CARGO_TARGET_DIR)=target", "--remap-path-prefix=$(CURDIR)=."
RELEASE_CARGO = env -u RUSTFLAGS -u CARGO_ENCODED_RUSTFLAGS $(CARGO)
RELEASE_CONFIG = --config 'target."cfg(all())".rustflags=[$(REMAP_FLAGS)]'
MACHINE_PATHS = -e '$(CARGO_HOME_DIR)/registry/' -e '$(CARGO_HOME_DIR)/git/' -e '$(CURDIR)/crates/' -e '$(CURDIR)/vendor/' $(if $(filter /%,$(CARGO_TARGET_DIR)),-e '$(CARGO_TARGET_DIR)/') $(if $(RUST_SRC),-e '$(RUST_SRC)/library/')
# $(call no-machine-paths,DIR,NAMES): stop unless each DIR/NAME is readable and names none of them.
define no-machine-paths
	@for bin in $(2); do \
	  [ -r $(1)/$$bin ] || { echo "rmuxai: cannot read $(1)/$$bin to check it" >&2; exit 1; }; \
	  if LC_ALL=C grep -a -q -F $(MACHINE_PATHS) $(1)/$$bin; then \
	    echo "rmuxai: $(1)/$$bin names where a source file sits on this machine: not copied. It names:" >&2; \
	    LC_ALL=C grep -a -o -F $(MACHINE_PATHS) $(1)/$$bin | sort -u | head -6 >&2; exit 1; \
	  fi; \
	done
endef

all: build

# Every release build depends on this. With no home directory there is nothing to remap; without
# rustc the toolchain's sources cannot be named, and a toolchain that keeps them outside the home
# directory (Homebrew's) would go into the binary unremapped and unchecked.
release-env:
	@[ -n "$(filter-out /,$(HOME))" ] || { echo "rmuxai: HOME is unset or /, so a release build has no home directory to keep out of its binaries" >&2; exit 1; }
	@[ -n "$(RUST_ID)" ] || { echo "rmuxai: cannot run rustc (it has to be on PATH), so a release build cannot name its toolchain's sources" >&2; exit 1; }
	@[ -z "$$RUSTFLAGS$$CARGO_ENCODED_RUSTFLAGS" ] || echo "rmuxai: RUSTFLAGS is set in the environment and is not applied to a release build (the Makefile says why)" >&2

# make read-back DIR=<dir> NAMES="<file> ...": the same check on any files. install runs it on
# $(BUILD_DIR), which may hold an older build; test-read-back proves it can fail.
read-back:
	@[ -n "$(DIR)" ] && [ -n "$(NAMES)" ] || { echo 'usage: make read-back DIR=<dir> NAMES="<file> ..."' >&2; exit 2; }
	$(call no-machine-paths,$(DIR),$(NAMES))

# A file holding one source path of each kind is refused; the same paths remapped pass.
READ_BACK_CASES = registry git crates vendor $(if $(filter /%,$(CARGO_TARGET_DIR)),target) $(if $(RUST_SRC),toolchain)
test-read-back:
	@d=$$(mktemp -d) || exit 1; \
	printf '%s\n' '~/.cargo/registry/src/x/lib.rs' './crates/agent/src/main.rs' 'target/release/build/x/out/gen.rs' '/rustc/0000/library/core/src/lib.rs' > "$$d/clean"; \
	printf '%s\n' '$(CARGO_HOME_DIR)/registry/src/x/lib.rs' > "$$d/registry"; \
	printf '%s\n' '$(CARGO_HOME_DIR)/git/checkouts/x/lib.rs' > "$$d/git"; \
	printf '%s\n' '$(CURDIR)/crates/agent/src/main.rs' > "$$d/crates"; \
	printf '%s\n' '$(CURDIR)/vendor/zenoh/src/lib.rs' > "$$d/vendor"; \
	printf '%s\n' '$(CARGO_TARGET_DIR)/release/build/x/out/gen.rs' > "$$d/target"; \
	printf '%s\n' '$(RUST_SRC)/library/core/src/lib.rs' > "$$d/toolchain"; \
	rc=0; \
	$(MAKE) --no-print-directory read-back DIR="$$d" NAMES=clean || { echo "test-read-back: a file with only remapped paths was refused" >&2; rc=1; }; \
	for f in $(READ_BACK_CASES); do \
	  if $(MAKE) --no-print-directory read-back DIR="$$d" NAMES=$$f 2>/dev/null; then echo "test-read-back: $$f was not refused" >&2; rc=1; fi; \
	done; \
	for f in clean registry git crates vendor target toolchain; do rm -f "$$d/$$f"; done; rmdir "$$d"; \
	[ $$rc -eq 0 ] && echo "test-read-back: ok (1 remapped file passed; $(words $(READ_BACK_CASES)) refused: $(strip $(READ_BACK_CASES)))" || exit 1

build: release-env
	@mkdir -p $(BUILD_DIR)
	$(RELEASE_CARGO) build --release -p agent -p agent-busd $(AGENT_FEATURE_FLAGS) $(RELEASE_CONFIG)
	$(call no-machine-paths,$(CARGO_TARGET_DIR)/release,agent agent-busd)
	cp $(CARGO_TARGET_DIR)/release/agent $(BUILD_DIR)/agent
	cp $(CARGO_TARGET_DIR)/release/agent-busd $(BUILD_DIR)/agent-busd
	@echo "Built $(BUILD_DIR)/agent and $(BUILD_DIR)/agent-busd"

build-tools: release-env
	@mkdir -p $(BUILD_DIR)
	$(RELEASE_CARGO) build --release -p push-scan -p disk-sweep -p fleet-deploy $(RELEASE_CONFIG)
	$(call no-machine-paths,$(CARGO_TARGET_DIR)/release,push-scan disk-sweep fleet-deploy)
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
	CARGO_TARGET_DIR=$(VENDOR_TARGET_DIR) $(CARGO) test --manifest-path vendor/zenoh/Cargo.toml --locked --features test --lib -- network::tests net::tests::regions::interest api::session::tests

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
	$(call no-machine-paths,$(BUILD_DIR),agent agent-busd)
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

macos: release-env
	@[ "$$(uname)" = Darwin ] || { echo "make macos runs on a Mac (it needs the system linker and codesign)"; exit 1; }
	@mkdir -p $(BUILD_DIR)
	$(RELEASE_CARGO) rustc --release -p agent --bin agent $(RELEASE_CONFIG) -- -C link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$(MACOS_INFO_PLIST)
	$(RELEASE_CARGO) rustc --release -p agent-busd --bin agent-busd $(RELEASE_CONFIG) -- -C link-arg=-Wl,-sectcreate,__TEXT,__info_plist,$(MACOS_INFO_PLIST)
	$(call no-machine-paths,$(CARGO_TARGET_DIR)/release,agent agent-busd)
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
arm64: release-env
	@mkdir -p $(ARM64_DIR)
	$(RELEASE_CARGO) zigbuild --release -p agent -p agent-busd --target aarch64-unknown-linux-musl $(RELEASE_CONFIG)
	$(call no-machine-paths,$(CARGO_TARGET_DIR)/aarch64-unknown-linux-musl/release,agent agent-busd)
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
	$(CARGO) test -p push-scan -p disk-sweep -p fleet-deploy
	./scripts/test-wt.sh
	@$(MAKE) --no-print-directory test-read-back
