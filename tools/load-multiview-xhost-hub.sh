#!/usr/bin/env bash
# Stage 4 cross-host hub helper for `load-multiview` (Linux hub side, task t133).
# Checks with `ss` right before binding that both BounceProxy and control ports
# are free, fails cleanly if either is busy, keeps both listeners up only for
# the duration of the run, and verifies zero scratch leftovers afterwards.

set -euo pipefail

DEFAULT_SCRATCH_ROOT="/tmp/rmxl-x"
DEFAULT_HOST_NAME="hub-x"
DEFAULT_PEER_HOST="mac-x"
DEFAULT_PROXY_PORT="5201"
DEFAULT_CTRL_PORT="8080"

die() {
    printf '[xhost-hub] ERROR: %s\n' "$*" >&2
    exit 1
}

info() {
    printf '[xhost-hub] %s\n' "$*"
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

assert_port_free() {
    local port="$1"
    local hits
    hits="$(ss -tlnH "sport = :${port}" 2>/dev/null || true)"
    if [[ -n "$hits" ]]; then
        printf '[xhost-hub] ERROR: TCP port %s is already in use:\n%s\n' "$port" "$hits" >&2
        exit 1
    fi
    info "OK: TCP port $port is free (verified via ss)"
}

cmd_init() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local host="$DEFAULT_HOST_NAME"
    local bind_ip=""
    local proxy_port="$DEFAULT_PROXY_PORT"
    local load_bin=""

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --host-name) host="$2"; shift 2 ;;
            --bind-ip) bind_ip="$2"; shift 2 ;;
            --proxy-port) proxy_port="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            *) die "unknown init arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"
    [[ -n "$bind_ip" ]] || die "init requires --bind-ip <lan-ip>"
    [[ -n "$load_bin" && -x "$load_bin" ]] || die "init requires --load-bin <path/to/load-multiview>"

    rm -rf "$root"
    mkdir -p "$root"
    chmod 700 "$root"

    "$load_bin" \
        --xhost-hub-init \
        --scratch-root "$root" \
        --host-name "$host" \
        --proxy-url "tls://${bind_ip}:${proxy_port}" \
        --export-pub "$root/${host}.pub.json" \
        --token-out "$root/ctrl.token"

    info "init complete: bundle=$root/${host}.pub.json token=$root/ctrl.token"
}

cmd_trust() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local peer_pub=""
    local load_bin=""

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --peer-pub) peer_pub="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            *) die "unknown trust arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"
    [[ -n "$peer_pub" && -f "$peer_pub" ]] || die "trust requires --peer-pub <mac-x.pub.json>"
    [[ -n "$load_bin" && -x "$load_bin" ]] || die "trust requires --load-bin <path/to/load-multiview>"

    "$load_bin" \
        --xhost-hub-trust \
        --scratch-root "$root" \
        --peer-pub "$peer_pub"
}

cmd_run() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local host="$DEFAULT_HOST_NAME"
    local peer="$DEFAULT_PEER_HOST"
    local bind_ip=""
    local proxy_port="$DEFAULT_PROXY_PORT"
    local ctrl_port="$DEFAULT_CTRL_PORT"
    local storm_mode="proxy"
    local terminals="16"
    local viewers="3"
    local cycles="2"
    local idle_secs="5"
    local load_bin=""
    local agent_bin=""
    local busd_bin=""
    local g3d_bin=""
    local g3d_termd_bin=""
    local termd_version="32ca8b7"
    local wall_cmd=""
    local wall_version=""
    local report=""
    local json_report=""

    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --host-name) host="$2"; shift 2 ;;
            --peer-host) peer="$2"; shift 2 ;;
            --bind-ip) bind_ip="$2"; shift 2 ;;
            --proxy-port) proxy_port="$2"; shift 2 ;;
            --ctrl-port) ctrl_port="$2"; shift 2 ;;
            --storm-mode) storm_mode="$2"; shift 2 ;;
            --terminals) terminals="$2"; shift 2 ;;
            --viewers) viewers="$2"; shift 2 ;;
            --cycles) cycles="$2"; shift 2 ;;
            --idle-secs) idle_secs="$2"; shift 2 ;;
            --load-bin) load_bin="$2"; shift 2 ;;
            --agent-bin) agent_bin="$2"; shift 2 ;;
            --busd-bin) busd_bin="$2"; shift 2 ;;
            --g3d-bin) g3d_bin="$2"; shift 2 ;;
            --g3d-termd-bin) g3d_termd_bin="$2"; shift 2 ;;
            --termd-version) termd_version="$2"; shift 2 ;;
            --wall-viewer-cmd) wall_cmd="$2"; shift 2 ;;
            --wall-viewer-version) wall_version="$2"; shift 2 ;;
            --report) report="$2"; shift 2 ;;
            --json-report) json_report="$2"; shift 2 ;;
            *) die "unknown run arg: $1" ;;
        esac
    done

    assert_safe_scratch_root "$root"
    [[ -n "$bind_ip" ]] || die "run requires --bind-ip <lan-ip>"
    [[ -n "$load_bin" && -x "$load_bin" ]] || die "run requires --load-bin <path/to/load-multiview>"
    [[ -f "$root/ctrl.token" ]] || die "missing $root/ctrl.token (run 'init' first)"

    # Requirement: verify with `ss` right before binding that both ports are free.
    assert_port_free "$proxy_port"
    assert_port_free "$ctrl_port"

    local args=(
        --xhost-hub
        --scratch-root "$root"
        --host-name "$host"
        --peer-host "$peer"
        --proxy-bind "${bind_ip}:${proxy_port}"
        --ctrl-bind "${bind_ip}:${ctrl_port}"
        --ctrl-token-file "$root/ctrl.token"
        --terminals-per-host "$terminals"
        --viewers-per-host "$viewers"
        --cycles "$cycles"
        --idle-window-secs "$idle_secs"
        --storm-mode "$storm_mode"
        --termd-version "$termd_version"
    )
    [[ -n "$agent_bin" ]] && args+=(--agent-bin "$agent_bin")
    [[ -n "$busd_bin" ]] && args+=(--busd-bin "$busd_bin")
    [[ -n "$g3d_bin" ]] && args+=(--g3d-bin "$g3d_bin")
    [[ -n "$g3d_termd_bin" ]] && args+=(--g3d-termd-bin "$g3d_termd_bin")
    if [[ -n "$wall_cmd" ]]; then
        args+=(--wall-viewer-cmd "$wall_cmd")
        [[ -n "$wall_version" ]] && args+=(--wall-viewer-version "$wall_version")
    else
        args+=(--exercise-wall-seam)
    fi
    [[ -n "$report" ]] && args+=(--report "$report")
    [[ -n "$json_report" ]] && args+=(--json-report "$json_report")

    "$load_bin" "${args[@]}"
}

cmd_cleanup() {
    local root="$DEFAULT_SCRATCH_ROOT"
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            *) die "unknown cleanup arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"

    if [[ -f "$root/pids" ]]; then
        local pid args
        while read -r pid; do
            [[ "$pid" =~ ^[0-9]+$ ]] || continue
            args="$(ps -p "$pid" -o args= 2>/dev/null || true)"
            if [[ "$args" == *"$root"* ]]; then
                kill -CONT "$pid" 2>/dev/null || true
                kill -TERM "$pid" 2>/dev/null || true
                info "verified & signalled scratch PID $pid"
            fi
        done < "$root/pids"
        sleep 1
        while read -r pid; do
            [[ "$pid" =~ ^[0-9]+$ ]] || continue
            args="$(ps -p "$pid" -o args= 2>/dev/null || true)"
            if [[ "$args" == *"$root"* ]]; then
                kill -KILL "$pid" 2>/dev/null || true
            fi
        done < "$root/pids"
    fi
    rm -rf "$root"
    info "cleanup complete ($root removed)"
}

cmd_verify() {
    local root="$DEFAULT_SCRATCH_ROOT"
    local proxy_port="$DEFAULT_PROXY_PORT"
    local ctrl_port="$DEFAULT_CTRL_PORT"
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --scratch-root) root="$2"; shift 2 ;;
            --proxy-port) proxy_port="$2"; shift 2 ;;
            --ctrl-port) ctrl_port="$2"; shift 2 ;;
            *) die "unknown verify arg: $1" ;;
        esac
    done
    assert_safe_scratch_root "$root"

    local bad=0
    local procs
    procs="$(ps -eo pid=,args= | awk -v r="$root" '
        (index($0, r) > 0 || $0 ~ /--ns ld-(ag|wall)/) && $0 !~ /awk/ && $0 !~ /load-multiview-xhost-hub\.sh/
    ' || true)"
    if [[ -n "$procs" ]]; then
        printf '[xhost-hub] FAIL: lingering scratch processes:\n%s\n' "$procs" >&2
        bad=1
    else
        info "OK: zero scratch processes running"
    fi
    if [[ -e "$root" ]]; then
        printf '[xhost-hub] FAIL: scratch dir still exists: %s\n' "$root" >&2
        bad=1
    else
        info "OK: scratch dir $root is absent"
    fi
    assert_port_free "$proxy_port"
    assert_port_free "$ctrl_port"
    [[ "$bad" -eq 0 ]] || exit 1
    info "verify PASS"
}

usage() {
    cat >&2 <<'EOF'
Usage: tools/load-multiview-xhost-hub.sh <subcommand> [options]

Subcommands:
  init     --bind-ip <LAN_IP> --load-bin <BIN> [--proxy-port 5201] [--scratch-root /tmp/rmxl-x]
  trust    --peer-pub <mac-x.pub.json> --load-bin <BIN> [--scratch-root /tmp/rmxl-x]
  run      --bind-ip <LAN_IP> --load-bin <BIN> [--proxy-port 5201] [--ctrl-port 8080] [--storm-mode proxy|sigstop|pmset] ...
  cleanup  [--scratch-root /tmp/rmxl-x]
  verify   [--scratch-root /tmp/rmxl-x] [--proxy-port 5201] [--ctrl-port 8080]
EOF
}

[[ $# -ge 1 ]] || { usage; exit 2; }
sub="$1"
shift
case "$sub" in
    init) cmd_init "$@" ;;
    trust) cmd_trust "$@" ;;
    run) cmd_run "$@" ;;
    cleanup) cmd_cleanup "$@" ;;
    verify) cmd_verify "$@" ;;
    -h|--help) usage ;;
    *) die "unknown subcommand: $sub" ;;
esac
