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
OWNER_EMAIL="owner""@example.com"
OTHER_EMAIL="other""@example.com"
FAKE_KEY="-----BEGIN ""OPENSSH PRIVATE KEY-----"
PRIV_HOST="secret""host99"

# Temporary private patterns file with CRLF and trailing spaces (never touches ~/.config/push-scan/patterns.txt).
PATTERNS="${TMP_ROOT}/patterns.txt"
printf '# Comment line\r\n%s   \r\n\r\ncustom-token-[0-9]+  \t\r\n' "$PRIV_HOST" > "$PATTERNS"

# Set up a bare origin and working repo whose configured user.email is a real-looking public address.
ORIGIN="${TMP_ROOT}/origin.git"
REPO="${TMP_ROOT}/repo"
git init -q --bare -b main "$ORIGIN"
git init -q -b main "$REPO"
git -C "$REPO" config user.name "Repo Owner"
git -C "$REPO" config user.email "$OWNER_EMAIL"
git -C "$REPO" remote add origin "$ORIGIN"
printf 'clean base\n' > "${REPO}/base.txt"
git -C "$REPO" add base.txt
git -C "$REPO" commit -q -m "initial commit"
git -C "$REPO" push -q -u origin main

# 1. Clean branch with safe placeholders (/home/user, noreply@...) and configured
#    user.name/user.email passes with exit 0.
git -C "$REPO" checkout -q -b clean-br origin/main
cat > "${REPO}/safe.txt" <<'EOF'
Path: /home/user/dev/project
Co-Authored-By: Helper <noreply@example.com>
EOF
git -C "$REPO" add safe.txt
git -C "$REPO" commit -q -m "safe docs using /home/user and noreply@example.com"

out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN")"
assert_contains "$out" "clean" "clean range output"

# 2. Missing or comment-only private patterns file exits 2 unless --builtin-only is passed.
rc=0
stderr_out="$(cd "$REPO" && env -u PUSH_SCAN_PATTERNS HOME="${TMP_ROOT}/empty-home" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 2 ]] || fail "expected exit 2 when private patterns file is missing, got $rc: $stderr_out"
assert_contains "$stderr_out" "private patterns file not found" "missing patterns error"
assert_contains "$stderr_out" "--builtin-only" "missing patterns hint"

EMPTY_PATTERNS="${TMP_ROOT}/empty-patterns.txt"
printf '# only comments\n\n   # indented comment\n   \n' > "$EMPTY_PATTERNS"
rc=0
stderr_out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$EMPTY_PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 2 ]] || fail "expected exit 2 on comment-only patterns file, got $rc: $stderr_out"
assert_contains "$stderr_out" "no active patterns" "comment-only patterns error"

out="$(cd "$REPO" && env -u PUSH_SCAN_PATTERNS HOME="${TMP_ROOT}/empty-home" "$SCAN" --builtin-only)"
assert_contains "$out" "clean" "--builtin-only clean output"

# 3. Hit in added lines: /home/<x> (even on same line as /home/user), macOS home path, email,
#    private key, case-insensitive private pattern (with CRLF/trailing spaces in patterns file).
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

git -C "$REPO" checkout -q -b bad-rename origin/main
git -C "$REPO" mv base.txt "renamed-${PRIV_HOST}.txt"
git -C "$REPO" commit -q -m "rename file"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on renamed filename hit, got $rc: $out"
assert_contains "$out" "renamed-${PRIV_HOST}.txt:0: ${PRIV_HOST}" "renamed filename hit"

# 6. Per-commit history: add-then-remove content STILL caught.
git -C "$REPO" checkout -q -b add-then-remove origin/main
printf 'leaked %s here\n' "$PRIV_HOST" > "${REPO}/ephemeral.txt"
git -C "$REPO" add ephemeral.txt
git -C "$REPO" commit -q -m "add secret"
printf 'clean now\n' > "${REPO}/ephemeral.txt"
git -C "$REPO" commit -q -am "remove secret"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on add-then-remove commit history, got $rc: $out"
assert_contains "$out" "ephemeral.txt:1: ${PRIV_HOST}" "add-then-remove hit"

# 7. Per-commit history: add leaking filename then rename to clean name STILL caught.
git -C "$REPO" checkout -q -b add-then-rename origin/main
printf 'clean body\n' > "${REPO}/${PRIV_HOST}-temp.txt"
git -C "$REPO" add "${PRIV_HOST}-temp.txt"
git -C "$REPO" commit -q -m "add bad filename"
git -C "$REPO" mv "${PRIV_HOST}-temp.txt" "clean-name.txt"
git -C "$REPO" commit -q -m "rename to clean"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on add-then-rename filename history, got $rc: $out"
assert_contains "$out" "${PRIV_HOST}-temp.txt:0: ${PRIV_HOST}" "add-then-rename hit"

# 8. diff.noprefix=true, quoted path, and added line starting with "++ ".
git -C "$REPO" checkout -q -b header-edges origin/main
git -C "$REPO" config diff.noprefix true
QUOTED_FILE='weird"quote.txt'
{
    printf '++ %s on plus-plus line\n' "$PRIV_HOST"
    printf 'second line %s\n' "$FAKE_HOME"
} > "${REPO}/${QUOTED_FILE}"
git -C "$REPO" add -- "$QUOTED_FILE"
git -C "$REPO" commit -q -m "add quoted file and ++ line"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 with diff.noprefix=true + quoted path + ++ line, got $rc: $out"
assert_contains "$out" ":1: ${PRIV_HOST}" "++ line hit under diff.noprefix=true"
assert_contains "$out" ":2: ${FAKE_HOME}" "quoted path line 2 hit"
git -C "$REPO" config --unset diff.noprefix

# 9. Author and committer scanning: different author/committer hits; configured identity passes.
git -C "$REPO" checkout -q -b bad-author origin/main
printf 'clean content\n' > "${REPO}/author-test.txt"
git -C "$REPO" add author-test.txt
GIT_AUTHOR_NAME="Different Person" GIT_AUTHOR_EMAIL="$OTHER_EMAIL" \
    git -C "$REPO" commit -q -m "commit by different author"
sha_author="$(git -C "$REPO" rev-parse --short HEAD)"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on non-configured author identity, got $rc: $out"
assert_contains "$out" "commit ${sha_author}: ${OTHER_EMAIL}" "different author hit"

git -C "$REPO" checkout -q -b bad-committer origin/main
printf 'clean content\n' > "${REPO}/committer-test.txt"
git -C "$REPO" add committer-test.txt
GIT_COMMITTER_NAME="${PRIV_HOST}" GIT_COMMITTER_EMAIL="$OWNER_EMAIL" \
    git -C "$REPO" commit -q -m "commit by different committer"
sha_committer="$(git -C "$REPO" rev-parse --short HEAD)"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on non-configured committer identity, got $rc: $out"
assert_contains "$out" "commit ${sha_committer}: ${PRIV_HOST}" "different committer hit"

# 10. Binary file containing NUL bytes and ESC control chars is scanned and sanitized.
git -C "$REPO" checkout -q -b bad-binary origin/main
printf '\x00\x01\x1b[31m%s\x1b[0m\x00\xff\n' "$PRIV_HOST" > "${REPO}/blob.bin"
git -C "$REPO" add blob.bin
git -C "$REPO" commit -q -m "add binary file"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on binary file hit, got $rc: $out"
assert_contains "$out" "blob.bin:1: ${PRIV_HOST}" "binary file hit"
if printf '%s' "$out" | LC_ALL=C grep -q $'\x1b'; then
    fail "control characters (ESC) were not stripped from output"
fi

# 11. Copies caught when diff.renames=copies, and root commits scanned when log.showRoot=false.
git -C "$REPO" checkout -q -b bad-copy origin/main
git -C "$REPO" config diff.renames copies
cp "${REPO}/base.txt" "${REPO}/${PRIV_HOST}-copy.txt"
git -C "$REPO" add "${PRIV_HOST}-copy.txt"
git -C "$REPO" commit -q -m "copy base file to leaking name"

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on copied filename with diff.renames=copies, got $rc: $out"
assert_contains "$out" "${PRIV_HOST}-copy.txt:0: ${PRIV_HOST}" "copied filename hit"
git -C "$REPO" config --unset diff.renames

git -C "$REPO" checkout -q --orphan orphan-root
git -C "$REPO" rm -rf -q .
printf 'root leak %s\n' "$PRIV_HOST" > "${REPO}/${PRIV_HOST}-root.txt"
git -C "$REPO" add "${PRIV_HOST}-root.txt"
git -C "$REPO" commit -q -m "root commit with leak"
git -C "$REPO" checkout -q -b merged-root origin/main
git -C "$REPO" merge -q --allow-unrelated-histories -m "merge orphan root" orphan-root
git -C "$REPO" config log.showRoot false

rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 on root commit with log.showRoot=false, got $rc: $out"
assert_contains "$out" "${PRIV_HOST}-root.txt:1: ${PRIV_HOST}" "root commit content hit"
assert_contains "$out" "${PRIV_HOST}-root.txt:0: ${PRIV_HOST}" "root commit path hit"
git -C "$REPO" config --unset log.showRoot

# 12. Explicit --base works when branch has no upstream.
git -C "$REPO" checkout -q -b no-upstream bad-binary
rc=0
out="$(cd "$REPO" && PUSH_SCAN_PATTERNS="$PATTERNS" "$SCAN" --base main 2>&1)" || rc=$?
[[ $rc -eq 1 ]] || fail "expected exit 1 with explicit --base main, got $rc: $out"
assert_contains "$out" "blob.bin:1: ${PRIV_HOST}" "--base main hit"

printf 'test-push-scan.sh: all checks passed\n'
