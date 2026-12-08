#!/usr/bin/env bash
# Driver script for `load-multiview` (P2-load-1): run through `agent run` so
# OOM isolation spares the caller's terminal.
#
# Usage:
#   agent run tools/load-multiview.sh [--no-build] [--preset small|spec] [flags...]
set -euo pipefail

SCRIPT_SRC="${AGENT_RUN_SCRIPT:-$0}"
REPO_ROOT="$(cd "$(dirname "$SCRIPT_SRC")/.." && pwd)"
cd "$REPO_ROOT"
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-/var/tmp/$(basename "$REPO_ROOT")-target}"
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-8}"

NO_BUILD=0
PASSTHROUGH=()
HAS_REPORT=0
PRESET="small"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-build)
      NO_BUILD=1
      shift
      ;;
    --report)
      HAS_REPORT=1
      PASSTHROUGH+=("$1")
      if [[ $# -ge 2 ]]; then
        PASSTHROUGH+=("$2")
        shift 2
      else
        shift
      fi
      ;;
    --report=*)
      HAS_REPORT=1
      PASSTHROUGH+=("$1")
      shift
      ;;
    --preset)
      if [[ $# -ge 2 ]]; then
        PRESET="$2"
        PASSTHROUGH+=("$1" "$2")
        shift 2
      else
        PASSTHROUGH+=("$1")
        shift
      fi
      ;;
    --preset=*)
      PRESET="${1#--preset=}"
      PASSTHROUGH+=("$1")
      shift
      ;;
    *)
      PASSTHROUGH+=("$1")
      shift
      ;;
  esac
done

# Raise soft RLIMIT_NOFILE up to 16384 (capped at hard limit) so large multi-host
# runs do not trip a low 1024 default soft limit.
HARD_NOFILE="$(ulimit -Hn 2>/dev/null || echo 1024)"
if [[ "$HARD_NOFILE" == "unlimited" ]]; then
  ulimit -Sn 16384 2>/dev/null || true
elif [[ "$HARD_NOFILE" =~ ^[0-9]+$ ]] && (( HARD_NOFILE > 1024 )); then
  TARGET_NOFILE=$(( HARD_NOFILE < 16384 ? HARD_NOFILE : 16384 ))
  ulimit -Sn "$TARGET_NOFILE" 2>/dev/null || true
fi

if (( NO_BUILD == 0 )); then
  cargo build -p agent -p agent-busd -p load-multiview
fi

BIN_DIR="$CARGO_TARGET_DIR/debug"
LOAD_BIN="$BIN_DIR/load-multiview"
AGENT_BIN="$BIN_DIR/agent"
BUSD_BIN="$BIN_DIR/agent-busd"

for b in "$LOAD_BIN" "$AGENT_BIN" "$BUSD_BIN"; do
  if [[ ! -x "$b" ]]; then
    echo "load-multiview.sh: missing workspace binary: $b" >&2
    exit 1
  fi
done

# Short /tmp scratch root keeps bus.sock / mux.sock well under the 103-byte sun_path limit.
SCRATCH_ROOT="/tmp/rmxl-$$"
rm -rf "$SCRATCH_ROOT"
mkdir -p "$SCRATCH_ROOT"
chmod 700 "$SCRATCH_ROOT"

CHILD_PID=""
cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [[ -n "$CHILD_PID" ]] && kill -0 "$CHILD_PID" 2>/dev/null; then
    kill -TERM "$CHILD_PID" 2>/dev/null || true
    for _ in 1 2 3 4 5 6 7 8 9 10; do
      kill -0 "$CHILD_PID" 2>/dev/null || break
      sleep 0.2
    done
    kill -KILL "$CHILD_PID" 2>/dev/null || true
    wait "$CHILD_PID" 2>/dev/null || true
  fi
  rm -rf "$SCRATCH_ROOT"
  exit "$rc"
}
trap cleanup EXIT INT TERM

REPORT_ARGS=()
if (( HAS_REPORT == 0 )); then
  REPORT_DIR="${LOAD_REPORT_DIR:-/var/tmp/rmuxai-load}"
  mkdir -p "$REPORT_DIR"
  STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
  REPORT_ARGS=(--report "$REPORT_DIR/report-${PRESET}-${STAMP}.md")
fi

RECORDED_CMD="agent run tools/load-multiview.sh"
for a in "${PASSTHROUGH[@]}"; do
  RECORDED_CMD+=" $a"
done

TIMEOUT_SECS="${LOAD_TIMEOUT:-300}"
CMD=(
  "$LOAD_BIN"
  --scratch-root "$SCRATCH_ROOT"
  --agent-bin "$AGENT_BIN"
  --busd-bin "$BUSD_BIN"
  --recorded-cmd "$RECORDED_CMD"
  "${REPORT_ARGS[@]}"
  "${PASSTHROUGH[@]}"
)

if command -v timeout >/dev/null 2>&1; then
  timeout --signal=TERM --kill-after=15 "$TIMEOUT_SECS" "${CMD[@]}" &
  CHILD_PID=$!
elif command -v gtimeout >/dev/null 2>&1; then
  gtimeout --signal=TERM --kill-after=15 "$TIMEOUT_SECS" "${CMD[@]}" &
  CHILD_PID=$!
else
  "${CMD[@]}" &
  CHILD_PID=$!
fi

wait "$CHILD_PID"
STATUS=$?
CHILD_PID=""
exit "$STATUS"
