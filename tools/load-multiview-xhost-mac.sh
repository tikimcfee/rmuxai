#!/usr/bin/env bash
# Stage 4 cross-host Mac helper for `load-multiview` (task t133).
# Runs strictly against scratch binary copies, scratch data dir, and scratch
# g3d-termd namespaces (ld-ag, ld-wall). Never touches the live bus, live
# termd namespaces, live store, installed binaries' .rmuxai/, or the real wall.
#
# Subcommands:
#   build       Fetch branch `load` into a detached /var/tmp worktree at --sha,
#               run macOS unit tests & build `load-multiview`, and build the
#               out-of-tree `wall-adapter` against a detached glyph3d-rs worktree.
#   init        Copy installed binaries into /tmp/rmxl-m/bin, initialize scratch
#               identity `mac-x`, and print `mac-x.pub.json`.
#   trust       Trust `hub-x.pub.json` in scratch ONLY and save control token.
#   start       Run `load-multiview --xhost-leaf` (foreground or --background).
#   stop        Verify PIDs from /tmp/rmxl-m/pids still run scratch binaries,
#               then SIGCONT + SIGTERM (+ SIGKILL fallback).
#   cleanup     Stop all verified scratch processes and remove /tmp/rmxl-m
#               (add --purge-builds after all Stage 4 runs finish).
#   verify      Confirm zero scratch processes, sockets, or dirs remain and
#               show live `agent bus status` untouched.
#   pmset-sleep Phase 4b ONLY: schedule one wakeorpoweron, sleep once, and
#               cancel ONLY the exact schedule entry created.

set -euo pipefail

export PATH="/opt/homebrew/bin:/usr/local/bin:$PATH"

DEFAULT_SCRATCH_ROOT="/tmp/rmxl-m"
DEFAULT_HOST_NAME="mac-x"
DEFAULT_RMUXAI_REPO="$HOME/dev/rmuxai"
DEFAULT_GLYPH3D_REPO="$HOME/dev/glyph3d-rs"
DEFAULT_REPO_URL="https://github.com/tikimcfee/rmuxai.git"
DEFAULT_GLYPH3D_SHA="7d15841a"
DEFAULT_WT_LOAD="/var/tmp/rmuxai-wt-load"
DEFAULT_LOAD_TARGET="/var/tmp/rmuxai-wt-load-target"
DEFAULT_GLYPH3D_WT="/var/tmp/glyph3d-rs-7d15841a"
DEFAULT_WALL_DIR="/var/tmp/rmxl-wall-adapter"
DEFAULT_WALL_TARGET="/var/tmp/rmxl-wall-adapter-target"

die() {
    printf '[xhost-mac] ERROR: %s\n' "$*" >&2
    exit 1
}

info() {
    printf '[xhost-mac] %s\n' "$*"
}

assert_safe_scratch_root() {
    local root="$1"
    case "$root" in
        /tmp/rmxl-*) ;;
        *) die "refusing scratch root outside /tmp/rmxl-*: $root" ;;
    esac
    case "$root" in
        *".."*|*" "*) die "invalid scratch root: $root" ;;
    esac
}

# Verify a PID still belongs to a scratch process rooted in $root before signalling,
# so a reused PID is never signalled.
pid_is_scratch() {
    local pid="$1"
    local root="$2"
    [[ "$pid" =~ ^[0-9]+$ ]] || return 1
    local args
    args="$(ps -p "$pid" -o args= 2>/dev/null || true)"
    [[ -n "$args" ]] || return 1
    case "$args" in
        "${root}/bin/"*) return 0 ;;
        *"${root}/"*)
            case "$args" in
                *load-multiview*|*wall-adapter*|*g3d-termd*|*agent-busd*|*"${root}/bin/agent"*)
                    return 0 ;;
            esac
            ;;
    esac
    return 1
}

signal_verified_pid() {
    local pid="$1"
    local root="$2"
    local sig="$3"
    if pid_is_scratch "$pid" "$root"; then
        kill "-${sig}" "$pid" 2>/dev/null || true
        return 0
    fi
    return 1
}

cmd_build() {
    local sha=""
    local rmuxai_repo="$DEFAULT_RMUXAI_REPO"
    local glyph3d_repo="$DEFAULT_GLYPH3D_REPO"
    local glyph3d_sha="$DEFAULT_GLYPH3D_SHA"
    local repo_url="$DEFAULT_REPO_URL"
    local skip_wall=0

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --sha) sha="$2"; shift 2 ;;
            --rmuxai-repo) rmuxai_repo="$2"; shift 2 ;;
            --glyph3d-repo) glyph3d_repo="$2"; shift 2 ;;
            --glyph3d-sha) glyph3d_sha="$2"; shift 2 ;;
            --repo-url) repo_url="$2"; shift 2 ;;
            --skip-wall-adapter) skip_wall=1; shift ;;
            *) die "unknown build arg: $1" ;;
        esac
    done

    [[ -n "$sha" ]] || die "build requires --sha <commit-sha>"
    [[ -d "$rmuxai_repo/.git" || -f "$rmuxai_repo/.git" ]] || die "rmuxai repo not found at $rmuxai_repo (pass --rmuxai-repo)"

    info "fetching branch 'load' from $repo_url into $rmuxai_repo (leaving current checkout untouched)"
    git -C "$rmuxai_repo" fetch "$repo_url" load
    git -C "$rmuxai_repo" cat-file -e "${sha}^{commit}" || die "commit $sha not found after fetch"

    if [[ -e "$DEFAULT_WT_LOAD" ]]; then
        info "replacing existing detached worktree $DEFAULT_WT_LOAD"
        git -C "$rmuxai_repo" worktree remove --force "$DEFAULT_WT_LOAD" 2>/dev/null || rm -rf "$DEFAULT_WT_LOAD"
    fi
    git -C "$rmuxai_repo" worktree add --detach "$DEFAULT_WT_LOAD" "$sha"
    local actual_sha
    actual_sha="$(git -C "$DEFAULT_WT_LOAD" rev-parse HEAD)"
    info "checked out detached rmuxai worktree $DEFAULT_WT_LOAD at $actual_sha"

    info "running macOS unit tests for load-multiview"
    CARGO_TARGET_DIR="$DEFAULT_LOAD_TARGET" \
        cargo test --manifest-path "$DEFAULT_WT_LOAD/Cargo.toml" -p load-multiview

    info "building release load-multiview into $DEFAULT_LOAD_TARGET"
    CARGO_TARGET_DIR="$DEFAULT_LOAD_TARGET" \
        cargo build --manifest-path "$DEFAULT_WT_LOAD/Cargo.toml" --release -p load-multiview
    info "built $DEFAULT_LOAD_TARGET/release/load-multiview"

    if [[ "$skip_wall" -eq 0 ]]; then
        [[ -d "$glyph3d_repo/.git" || -f "$glyph3d_repo/.git" ]] || \
            die "glyph3d-rs repo not found at $glyph3d_repo (pass --glyph3d-repo or --skip-wall-adapter)"
        git -C "$glyph3d_repo" cat-file -e "${glyph3d_sha}^{commit}" || \
            die "glyph3d-rs commit $glyph3d_sha not found in $glyph3d_repo"

        if [[ -e "$DEFAULT_GLYPH3D_WT" ]]; then
            info "replacing existing detached glyph3d-rs worktree $DEFAULT_GLYPH3D_WT"
            git -C "$glyph3d_repo" worktree remove --force "$DEFAULT_GLYPH3D_WT" 2>/dev/null || rm -rf "$DEFAULT_GLYPH3D_WT"
        fi
        git -C "$glyph3d_repo" worktree add --detach "$DEFAULT_GLYPH3D_WT" "$glyph3d_sha"
        local actual_g3d_sha
        actual_g3d_sha="$(git -C "$DEFAULT_GLYPH3D_WT" rev-parse --short HEAD)"
        info "checked out detached glyph3d-rs worktree $DEFAULT_GLYPH3D_WT at $actual_g3d_sha (never modifying $glyph3d_repo)"

        local tmpl="$DEFAULT_WT_LOAD/tools/load-multiview/wall-adapter/main.rs.tmpl"
        [[ -f "$tmpl" ]] || die "missing wall-adapter template at $tmpl"
        rm -rf "$DEFAULT_WALL_DIR"
        mkdir -p "$DEFAULT_WALL_DIR/src"
        cp "$tmpl" "$DEFAULT_WALL_DIR/src/main.rs"
        cat > "$DEFAULT_WALL_DIR/Cargo.toml" <<EOF
[package]
name = "wall-adapter"
version = "0.1.0"
edition = "2021"
description = "Out-of-tree JSONL v1 seam adapter driving glyph3d-rs crates/term-session for t133."

[dependencies]
serde_json = "1"
term-cells = { path = "${DEFAULT_GLYPH3D_WT}/crates/term-cells" }
term-session = { path = "${DEFAULT_GLYPH3D_WT}/crates/term-session" }
wall-core = { path = "${DEFAULT_GLYPH3D_WT}/crates/wall-core" }
EOF
        info "building out-of-tree release wall-adapter into $DEFAULT_WALL_TARGET"
        CARGO_TARGET_DIR="$DEFAULT_WALL_TARGET" \
            cargo build --manifest-path "$DEFAULT_WALL_DIR/Cargo.toml" --release
        info "built $DEFAULT_WALL_TARGET/release/wall-adapter (glyph3d-rs $actual_g3d_sha)"
    else
        info "skipped wall-adapter build (--skip-wall-adapter)"
    fi

    info "build complete"
}

cmd_init() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local host="$DEFAULT_HOST_NAME"
    local load_bin="$DEFAULT_LOAD_TARGET/release/load-multiview"

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --host-name) host="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            *) die "unknown init arg: $1" ;;
        esac
    done

    assert_safe_scratch_root "$root"
    [[ -x "$load_bin" ]] || die "load-multiview binary not found at $load_bin (run 'build' first)"

    if [[ -f "$root/pids" ]]; then
        while read -r pid; do
            [[ -n "$pid" ]] || continue
            if pid_is_scratch "$pid" "$root"; then
                die "scratch process PID $pid is still running for $root; run 'stop' or 'cleanup' first"
            fi
        done < "$root/pids"
    fi

    rm -rf "$root"
    mkdir -p "$root/bin" "$root/bus" "$root/t" "$root/h" "$root/logs" "$root/state"
    chmod 700 "$root" "$root/bin" "$root/bus" "$root/t" "$root/h" "$root/logs" "$root/state"

    local b src
    for b in agent agent-busd g3d g3d-termd; do
        src="$(command -v "$b" 2>/dev/null || true)"
        [[ -n "$src" && -x "$src" ]] || die "installed binary '$b' not found on PATH ($PATH)"
        cp -p "$src" "$root/bin/$b"
        info "copied $src -> $root/bin/$b"
    done

    info "binary versions & sha256:"
    "$root/bin/agent" --version || true
    "$root/bin/g3d-termd" --version || true
    shasum -a 256 "$root/bin/agent" "$root/bin/agent-busd" "$root/bin/g3d" "$root/bin/g3d-termd"

    local pub_out="$root/${host}.pub.json"
    "$load_bin" \
        --xhost-leaf-init \
        --scratch-root "$root" \
        --host-name "$host" \
        --export-pub "$pub_out"

    info "init complete; send the following public bundle ($pub_out) to the hub:"
    cat "$pub_out"
    printf '\n'
}

cmd_trust() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local peer_pub=""
    local token=""
    local token_file=""
    local load_bin="$DEFAULT_LOAD_TARGET/release/load-multiview"

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --peer-pub) peer_pub="$2"; shift 2 ;;
            --token) token="$2"; shift 2 ;;
            --token-file) token_file="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            *) die "unknown trust arg: $1" ;;
        esac
    done

    assert_safe_scratch_root "$root"
    [[ -n "$peer_pub" && -f "$peer_pub" ]] || die "trust requires --peer-pub <hub-x.pub.json>"
    [[ -x "$load_bin" ]] || die "load-multiview binary not found at $load_bin"

    "$load_bin" \
        --xhost-leaf-trust \
        --scratch-root "$root" \
        --peer-pub "$peer_pub"

    if [[ -n "$token_file" ]]; then
        [[ -f "$token_file" ]] || die "token file not found: $token_file"
        cp "$token_file" "$root/ctrl.token"
        chmod 600 "$root/ctrl.token"
        info "installed control token at $root/ctrl.token (mode 0600)"
    elif [[ -n "$token" ]]; then
        printf '%s\n' "$token" > "$root/ctrl.token"
        chmod 600 "$root/ctrl.token"
        info "saved control token to $root/ctrl.token (mode 0600)"
    fi
    info "trust complete (scratch dir $root/bus ONLY; live bus untouched)"
}

cmd_start() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local host="$DEFAULT_HOST_NAME"
    local ctrl_addr=""
    local token_file=""
    local terminals="16"
    local termd_version="32ca8b7"
    local wall_version="glyph3d-rs 7d15841a"
    local load_bin="$DEFAULT_LOAD_TARGET/release/load-multiview"
    local wall_bin="$DEFAULT_WALL_TARGET/release/wall-adapter"
    local no_wall=0
    local background=0

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --host-name) host="$2"; shift 2 ;;
            --ctrl-addr) ctrl_addr="$2"; shift 2 ;;
            --token-file) token_file="$2"; shift 2 ;;
            --terminals) terminals="$2"; shift 2 ;;
            --termd-version) termd_version="$2"; shift 2 ;;
            --wall-version) wall_version="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            --wall-bin) wall_bin="$2"; shift 2 ;;
            --no-wall-adapter) no_wall=1; shift ;;
            --background) background=1; shift ;;
            *) die "unknown start arg: $1" ;;
        esac
    done

    assert_safe_scratch_root "$root"
    [[ -n "$ctrl_addr" ]] || die "start requires --ctrl-addr <hub-ip:8080>"
    [[ -n "$token_file" ]] || token_file="$root/ctrl.token"
    [[ -f "$token_file" ]] || die "control token file not found at $token_file (pass --token-file or run 'trust --token ...')"
    [[ -x "$load_bin" ]] || die "load-multiview binary not found at $load_bin"
    [[ -x "$root/bin/agent" && -x "$root/bin/agent-busd" && -x "$root/bin/g3d-termd" ]] || \
        die "scratch binaries missing under $root/bin (run 'init' first)"

    local args=(
        --xhost-leaf
        --scratch-root "$root"
        --host-name "$host"
        --ctrl-addr "$ctrl_addr"
        --ctrl-token-file "$token_file"
        --terminals-per-host "$terminals"
        --agent-bin "$root/bin/agent"
        --busd-bin "$root/bin/agent-busd"
        --g3d-bin "$root/bin/g3d"
        --g3d-termd-bin "$root/bin/g3d-termd"
        --termd-version "$termd_version"
    )
    if [[ "$no_wall" -eq 0 && -x "$wall_bin" ]]; then
        args+=(--wall-viewer-cmd "$wall_bin" --wall-viewer-version "$wall_version")
        info "using real out-of-tree wall-adapter: $wall_bin ($wall_version)"
    else
        args+=(--exercise-wall-seam)
        info "using built-in mock wall-viewer seam"
    fi

    if [[ "$background" -eq 1 ]]; then
        local log_file="$root/leaf.log"
        nohup "$load_bin" "${args[@]}" > "$log_file" 2>&1 < /dev/null &
        local bg_pid=$!
        info "started xhost-leaf in background (pid=$bg_pid, log=$log_file)"
    else
        info "starting xhost-leaf in foreground (ctrl=$ctrl_addr, scratch=$root)"
        exec "$load_bin" "${args[@]}"
    fi
}

cmd_stop() {
    local root="$DEFAULT_SCRATCH_ROOT"
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            *) die "unknown stop arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"

    local signalled=0
    if [[ -f "$root/pids" ]]; then
        local pids=()
        local pid
        while read -r pid; do
            [[ -n "$pid" ]] || continue
            pids+=("$pid")
        done < "$root/pids"

        for pid in "${pids[@]}"; do
            if signal_verified_pid "$pid" "$root" CONT; then
                signal_verified_pid "$pid" "$root" TERM || true
                info "verified & sent SIGCONT+SIGTERM to scratch PID $pid"
                signalled=$((signalled + 1))
            fi
        done
        if [[ "$signalled" -gt 0 ]]; then
            sleep 1
            for pid in "${pids[@]}"; do
                if signal_verified_pid "$pid" "$root" KILL; then
                    info "sent SIGKILL fallback to lingering scratch PID $pid"
                fi
            done
        fi
    else
        info "no PID file at $root/pids"
    fi

    # Secondary verified sweep for any scratch binary under $root/bin/ or referencing $root
    # (never uses pkill -f / pgrep -f).
    local extra_pids
    extra_pids="$(ps -eo pid=,args= | awk -v r="$root" '
        index($0, r "/") > 0 && ($2 ~ /^\/tmp\/rmxl-/ || $2 ~ /load-multiview$/ || $2 ~ /wall-adapter$/) && $0 !~ /awk/ { print $1 }
    ' || true)"
    if [[ -n "$extra_pids" ]]; then
        local ep
        for ep in $extra_pids; do
            if signal_verified_pid "$ep" "$root" CONT; then
                signal_verified_pid "$ep" "$root" TERM || true
                info "verified & sent SIGCONT+SIGTERM to extra scratch PID $ep"
                signalled=$((signalled + 1))
            fi
        done
        sleep 1
        for ep in $extra_pids; do
            if signal_verified_pid "$ep" "$root" KILL; then
                info "sent SIGKILL fallback to extra scratch PID $ep"
            fi
        done
    fi

    info "stop complete (verified PIDs signalled: $signalled)"
}

cmd_cleanup() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local purge_builds=0
    local rmuxai_repo="$DEFAULT_RMUXAI_REPO"
    local glyph3d_repo="$DEFAULT_GLYPH3D_REPO"

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --purge-builds) purge_builds=1; shift ;;
            --rmuxai-repo) rmuxai_repo="$2"; shift 2 ;;
            --glyph3d-repo) glyph3d_repo="$2"; shift 2 ;;
            *) die "unknown cleanup arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"

    cmd_stop --scratch-root "$root"
    if [[ -e "$root" ]]; then
        rm -rf "$root"
        info "removed scratch directory $root"
    else
        info "scratch directory $root already absent"
    fi

    if [[ "$purge_builds" -eq 1 ]]; then
        if [[ -e "$DEFAULT_WT_LOAD" ]]; then
            git -C "$rmuxai_repo" worktree remove --force "$DEFAULT_WT_LOAD" 2>/dev/null || rm -rf "$DEFAULT_WT_LOAD"
            info "removed detached worktree $DEFAULT_WT_LOAD"
        fi
        if [[ -e "$DEFAULT_GLYPH3D_WT" ]]; then
            git -C "$glyph3d_repo" worktree remove --force "$DEFAULT_GLYPH3D_WT" 2>/dev/null || rm -rf "$DEFAULT_GLYPH3D_WT"
            info "removed detached worktree $DEFAULT_GLYPH3D_WT"
        fi
        rm -rf "$DEFAULT_LOAD_TARGET" "$DEFAULT_WALL_DIR" "$DEFAULT_WALL_TARGET"
        info "removed /var/tmp build artifacts ($DEFAULT_LOAD_TARGET, $DEFAULT_WALL_DIR, $DEFAULT_WALL_TARGET)"
    fi
    info "cleanup complete"
}

cmd_verify() {
    local root="$DEFAULT_SCRATCH_ROOT"
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            *) die "unknown verify arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"

    local bad=0
    local procs
    procs="$(ps -eo pid=,args= | awk -v r="$root" '
        (index($0, r) > 0 || $0 ~ /--ns ld-(ag|wall)/ || $2 ~ /load-multiview$/ || $2 ~ /wall-adapter$/) && $0 !~ /awk/ && $0 !~ /load-multiview-xhost-mac\.sh/
    ' || true)"
    if [[ -n "$procs" ]]; then
        printf '[xhost-mac] FAIL: lingering scratch processes:\n%s\n' "$procs" >&2
        bad=1
    else
        info "OK: zero scratch processes running"
    fi

    if [[ -e "$root" ]]; then
        printf '[xhost-mac] FAIL: scratch dir still exists: %s\n' "$root" >&2
        bad=1
    else
        info "OK: scratch dir $root is absent"
    fi

    local socks=""
    if command -v lsof >/dev/null 2>&1; then
        socks="$(lsof -U 2>/dev/null | awk -v r="$root" 'index($0, r) > 0 || /termd-ld-(ag|wall)\.sock/' || true)"
    fi
    if [[ -n "$socks" ]]; then
        printf '[xhost-mac] FAIL: lingering scratch Unix sockets:\n%s\n' "$socks" >&2
        bad=1
    else
        info "OK: zero scratch Unix sockets open"
    fi

    info "live bus check (read-only):"
    agent bus status || true

    [[ "$bad" -eq 0 ]] || exit 1
    info "verify PASS"
}

cmd_pmset_sleep() {
    local sleep_secs=25
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --sleep-secs) sleep_secs="$2"; shift 2 ;;
            *) die "unknown pmset-sleep arg: $1" ;;
        esac
    done
    [[ "$(uname)" == "Darwin" ]] || die "pmset-sleep only runs on macOS"
    [[ "$sleep_secs" =~ ^[0-9]+$ && "$sleep_secs" -ge 10 && "$sleep_secs" -le 120 ]] || \
        die "--sleep-secs must be between 10 and 120"

    info "existing pmset schedule before test:"
    pmset -g sched || true

    local wake_at
    wake_at="$(date -v+"${sleep_secs}"S "+%m/%d/%y %H:%M:%S")"
    info "scheduling single wakeorpoweron at '$wake_at' (${sleep_secs}s from now)"
    sudo pmset schedule wakeorpoweron "$wake_at"

    # Always cancel ONLY the exact schedule entry we created, even on error.
    cancel_exact_sched() {
        info "cancelling ONLY the exact schedule entry created: wakeorpoweron '$wake_at'"
        sudo pmset schedule cancel wakeorpoweron "$wake_at" 2>/dev/null || true
        info "pmset schedule after cancellation:"
        pmset -g sched || true
    }
    trap cancel_exact_sched EXIT

    info "putting Mac to sleep once via 'pmset sleepnow' (no manual bus probe)"
    pmset sleepnow
    # Give macOS a moment to enter/exit sleep before inspecting log & cleaning schedule.
    sleep 5
    info "Mac awake; recent pmset power log lines:"
    pmset -g log | tail -n 20 || true
}

usage() {
    cat >&2 <<'EOF'
Usage: tools/load-multiview-xhost-mac.sh <subcommand> [options]

Subcommands:
  build       --sha <COMMIT> [--rmuxai-repo DIR] [--glyph3d-repo DIR] [--glyph3d-sha SHA] [--skip-wall-adapter]
  init        [--scratch-root /tmp/rmxl-m] [--host-name mac-x]
  trust       --peer-pub <hub-x.pub.json> [--token <HEX> | --token-file <PATH>] [--scratch-root /tmp/rmxl-m]
  start       --ctrl-addr <HUB_IP:8080> [--token-file PATH] [--terminals 16] [--background] [--no-wall-adapter]
  stop        [--scratch-root /tmp/rmxl-m]
  cleanup     [--scratch-root /tmp/rmxl-m] [--purge-builds [--rmuxai-repo DIR] [--glyph3d-repo DIR]]
  verify      [--scratch-root /tmp/rmxl-m]
  pmset-sleep [--sleep-secs 25]

Repo overrides (for `build` and `cleanup --purge-builds`):
  --rmuxai-repo DIR   Local rmuxai git repo (default: $HOME/dev/rmuxai; e.g. ~/localdev/rmuxai)
  --glyph3d-repo DIR  Local glyph3d-rs git repo (default: $HOME/dev/glyph3d-rs; e.g. ~/localdev/glyph3d-rs)
EOF
}

[[ $# -ge 1 ]] || { usage; exit 2; }
sub="$1"
shift
case "$sub" in
    build) cmd_build "$@" ;;
    init) cmd_init "$@" ;;
    trust) cmd_trust "$@" ;;
    start) cmd_start "$@" ;;
    stop) cmd_stop "$@" ;;
    cleanup) cmd_cleanup "$@" ;;
    verify) cmd_verify "$@" ;;
    pmset-sleep) cmd_pmset_sleep "$@" ;;
    -h|--help) usage ;;
    *) die "unknown subcommand: $sub" ;;
esac
