#!/usr/bin/env bash
# Hermetic tests for scripts/push-scan.sh in temporary repositories.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
SCAN="${SCRIPT_DIR}/push-scan.sh"

TMP_ROOT="$(mktemp -d /tmp/push-scan-test.XXXXXX)"
cleanup() {
    rm -rf -- "$TMP_ROOT"
}
trap cleanup EXIT

fail() {
    printf 'FAIL: %s\n' "$*" >&2
    exit 1
}

assert_contains() {
    local haystack="$1" needle="$2" label="$3"
    if [[ "$haystack" != *"$needle"* ]]; then
        fail "$label: expected output to contain '$needle', got:
$haystack"
    fi
}

# Build synthetic sensitive strings without embedding literal matches in this test file.
FAKE_HOME="/home/""alice"
FAKE_HOME2="/home/""user2"
FAKE_MAC="/""Users""/""bob"
FAKE_EMAIL="alice""@example.com"
FAKE_EMAIL2="not-noreply""@example.com"
FAKE_KEY="-----BEGIN ""OPENSSH PRIVATE KEY-----"
PRIV_HOST="secret""host99"

# Temporary private patterns file (never touches ~/.config/push-scan/patterns.txt).
PATTERNS="${TMP_ROOT}/patterns.txt"
cat > "$PATTERNS" <<EOF
# Comment line
${PRIV_HOST}

custom-token-[0-9]+
EOF

# Set up a bare origin and working repo.
ORIGIN="${TMP_ROOT}/origin.git"
REPO="${TMP_ROOT}/repo"
git init -q --bare -b main "$ORIGIN"
git init -q -b main "$REPO"
git -C "$REPO" config user.name "Test User"
git -C "$REPO" config user.email "noreply@example.com"
git -C "$REPO" remote add origin "$ORIGIN"
printf 'clean base\n' > "${REPO}/base.txt"
git -C "$REPO" add base.txt
git -C "$REPO" commit -q -m "initial commit"
git -C "$REPO" push -q -u origin main

# 1. Clean branch with safe placeholders (/home/user, noreply@...) passes with exit 0.
git -C "$REPO" checkout -q -b clean-br origin/main
cat > "${REPO}/safe.txt" <<'EOF'
Path: /home/user/dev/project
Co-Authored-By: Helper <noreply@example.com>
EOF
git -C "$REPO" add safe.txt
git -C "$REPO" commit -q -m "safe docs using /home/user and noreply@example.com"

out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN")"
assert_contains "$out" "clean" "clean range output"

# 2. Missing default private patterns file warns on stderr and still runs built-ins.
stderr_out="$(cd "$REPO" && env -u PUSH_SCAN_PATTERNS HOME="${TMP_ROOT}/empty-home" "$SCAN" 2>&1 >/dev/null)"
assert_contains "$stderr_out" "warning: private patterns file" "missing patterns warning"

# 3. Hit in added lines: /home/<x> (even on same line as /home/user), macOS home path, email, private key,
#    and case-insensitive private pattern.
git -C "$REPO" checkout -q -b bad-lines origin/main
{
    printf 'ok line\n'
    printf 'both /home/user/ok and %s/secret and /home/user%s\n' "$FAKE_HOME" "$FAKE_HOME"
    printf 'mac path %s/work\n' "$FAKE_MAC"
    printf 'contact %s (and noreply@example.com and %s)\n' "$FAKE_EMAIL" "$FAKE_EMAIL2"
    printf '%s\n' "$FAKE_KEY"
    printf 'UPPERCASE HOST: %s\n' "$(printf '%s' "$PRIV_HOST" | tr '[:lower:]' '[:upper:]')"
    printf 'prefix check %s/work\n' "$FAKE_HOME2"
} > "${REPO}/leaks.txt"
git -C "$REPO" add leaks.txt
git -C "$REPO" commit -q -m "add sample file"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on added-line hits, got $rc: $out"
assert_contains "$out" "leaks.txt:2: ${FAKE_HOME}" "line hit /home/<x> alongside /home/user"
assert_contains "$out" "leaks.txt:3: ${FAKE_MAC}" "line hit macOS home path"
assert_contains "$out" "leaks.txt:4: ${FAKE_EMAIL}" "line hit email"
assert_contains "$out" "leaks.txt:4: ${FAKE_EMAIL2}" "line hit non-noreply email"
assert_contains "$out" "leaks.txt:5: ${FAKE_KEY}" "line hit private key"
assert_contains "$out" "leaks.txt:6: " "case-insensitive private pattern hit"
assert_contains "$out" "leaks.txt:7: ${FAKE_HOME2}" "line hit home-prefix"

# 4. Hit in commit message only.
git -C "$REPO" checkout -q -b bad-msg origin/main
printf 'harmless\n' > "${REPO}/harmless.txt"
git -C "$REPO" add harmless.txt
git -C "$REPO" commit -q -m "mention ${PRIV_HOST} in commit log"
sha="$(git -C "$REPO" rev-parse --short HEAD)"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on commit message hit, got $rc: $out"
assert_contains "$out" "commit ${sha}: ${PRIV_HOST}" "commit message hit"

# 5. Hit in added or renamed file name.
git -C "$REPO" checkout -q -b bad-filename origin/main
printf 'harmless\n' > "${REPO}/${PRIV_HOST}-notes.txt"
git -C "$REPO" add "${PRIV_HOST}-notes.txt"
git -C "$REPO" commit -q -m "add notes"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on added filename hit, got $rc: $out"
assert_contains "$out" "${PRIV_HOST}-notes.txt:0: ${PRIV_HOST}" "added filename hit"

# Rename a clean file to a leaking name.
git -C "$REPO" checkout -q -b bad-rename origin/main
git -C "$REPO" mv base.txt "renamed-${PRIV_HOST}.txt"
git -C "$REPO" commit -q -m "rename file"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on renamed filename hit, got $rc: $out"
assert_contains "$out" "renamed-${PRIV_HOST}.txt:0: ${PRIV_HOST}" "renamed filename hit"

# 6. Explicit --base works when branch has no upstream.
git -C "$REPO" checkout -q -b no-upstream HEAD~0
rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" --base main 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 with explicit --base main, got $rc: $out"
assert_contains "$out" "renamed-${PRIV_HOST}.txt:0: ${PRIV_HOST}" "--base main hit"

printf 'test-push-scan.sh: all checks passed\n'
