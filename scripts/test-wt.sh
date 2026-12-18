#!/usr/bin/env bash
# Hermetic tests for scripts/wt.sh in temporary repositories.
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
WT="${SCRIPT_DIR}/wt.sh"

TMP_ROOT="$(mktemp -d /tmp/wt-test.XXXXXX)"
TAG="wt-test-$$"
CLEANUP_TARGETS=()

cleanup() {
    local t
    for t in "${CLEANUP_TARGETS[@]:-}"; do
        [[ -n "$t" && "$t" == /var/tmp/${TAG}* ]] && rm -rf -- "$t"
    done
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

# Set up a bare origin remote and a main checkout named $TAG.
ORIGIN="${TMP_ROOT}/origin.git"
MAIN="${TMP_ROOT}/${TAG}"
git init -q --bare -b main "$ORIGIN"
git init -q -b main "$MAIN"
git -C "$MAIN" config user.name "Test User"
git -C "$MAIN" config user.email "noreply@example.com"
git -C "$MAIN" remote add origin "$ORIGIN"
printf 'hello\n' > "${MAIN}/README.md"
git -C "$MAIN" add README.md
git -C "$MAIN" commit -q -m "initial commit"
git -C "$MAIN" push -q -u origin main

# 1. Start without seed target (cold build).
TARGET_COLD="/var/tmp/${TAG}-wt-cold-target"
CLEANUP_TARGETS+=("$TARGET_COLD")
out="$(cd "$MAIN" && RMUXAI_SEED_TARGET="${TMP_ROOT}/no-such-seed" "$WT" start cold)"
assert_contains "$out" "No seed target" "cold start note"
assert_contains "$out" "cd ${TMP_ROOT}/${TAG}-wt-cold" "cold start cd line"
assert_contains "$out" "export CARGO_TARGET_DIR=${TARGET_COLD}" "cold start target line"
[[ -d "${TMP_ROOT}/${TAG}-wt-cold" ]] || fail "cold worktree directory missing"
[[ ! -e "$TARGET_COLD" ]] || fail "cold target should not be pre-created without seed"

# 2. Refuses duplicate branch, worktree, or existing target dir.
if (cd "$MAIN" && "$WT" start cold) >/dev/null 2>&1; then
    fail "expected duplicate start to fail"
fi
TARGET_PRE="/var/tmp/${TAG}-wt-preexist-target"
CLEANUP_TARGETS+=("$TARGET_PRE")
mkdir -p "$TARGET_PRE"
if (cd "$MAIN" && "$WT" start preexist) >/dev/null 2>&1; then
    fail "expected start with pre-existing target dir to fail"
fi
rm -rf -- "$TARGET_PRE"

# 3. Start with a warm seed target (+ vendor seed), invoked from ANOTHER worktree (cold).
SEED="${TMP_ROOT}/seed-target"
VENDOR_SEED="${SEED}-vendor"
mkdir -p "${SEED}/debug" "${VENDOR_SEED}/debug"
printf 'warm-artifact\n' > "${SEED}/debug/marker"
printf 'warm-vendor\n' > "${VENDOR_SEED}/debug/vendor-marker"
TARGET_FEAT="/var/tmp/${TAG}-wt-feat-target"
VENDOR_TARGET_FEAT="${TARGET_FEAT}-vendor"
CLEANUP_TARGETS+=("$TARGET_FEAT" "$VENDOR_TARGET_FEAT")
out="$(cd "${TMP_ROOT}/${TAG}-wt-cold" && RMUXAI_SEED_TARGET="$SEED" "$WT" start feat)"
assert_contains "$out" "Seeded target dir from ${SEED}" "seeded note"
assert_contains "$out" "Seeded vendor target dir from ${VENDOR_SEED}" "vendor seeded note"
assert_contains "$out" "cd ${TMP_ROOT}/${TAG}-wt-feat" "feat cd line"
assert_contains "$out" "export CARGO_TARGET_DIR=${TARGET_FEAT}" "feat target line"
[[ -f "${TARGET_FEAT}/debug/marker" ]] || fail "seeded file missing in target dir"
[[ "$(cat "${TARGET_FEAT}/debug/marker")" == "warm-artifact" ]] || fail "seeded file content mismatch"
[[ -f "${VENDOR_TARGET_FEAT}/debug/vendor-marker" ]] || fail "seeded file missing in vendor target dir"
[[ "$(cat "${VENDOR_TARGET_FEAT}/debug/vendor-marker")" == "warm-vendor" ]] || fail "seeded vendor file content mismatch"

# 4. Make a commit on feat and add an uncommitted file; clean must refuse without --force.
WT_FEAT="${TMP_ROOT}/${TAG}-wt-feat"
printf 'feature\n' > "${WT_FEAT}/feat.txt"
git -C "$WT_FEAT" add feat.txt
git -C "$WT_FEAT" commit -q -m "add feat"
printf 'dirty\n' > "${WT_FEAT}/dirty.txt"
if (cd "$MAIN" && "$WT" clean feat) >/dev/null 2>&1; then
    fail "expected clean on dirty worktree without --force to fail"
fi
[[ -d "$WT_FEAT" ]] || fail "dirty worktree should remain after refused clean"
[[ -d "$TARGET_FEAT" ]] || fail "target dir should remain after refused clean"

# 5. clean --force removes dirty worktree, target, and vendor target, but keeps unmerged branch.
out="$(cd "${TMP_ROOT}/${TAG}-wt-cold" && "$WT" clean feat --force)"
assert_contains "$out" "Removed worktree: ${WT_FEAT}" "force clean worktree"
assert_contains "$out" "Kept branch feat (not merged into origin/main)" "unmerged branch kept"
assert_contains "$out" "Removed target dir: ${TARGET_FEAT}" "force clean target"
assert_contains "$out" "Removed vendor target dir: ${VENDOR_TARGET_FEAT}" "force clean vendor target"
[[ ! -e "$WT_FEAT" ]] || fail "feat worktree should be removed"
[[ ! -e "$TARGET_FEAT" ]] || fail "feat target should be removed"
[[ ! -e "$VENDOR_TARGET_FEAT" ]] || fail "feat vendor target should be removed"
git -C "$MAIN" show-ref --verify --quiet "refs/heads/feat" || fail "unmerged branch feat should still exist"

# 5b. clean also removes an orphaned -target-vendor directory when worktree/branch/target are gone.
ORPHAN_VENDOR="/var/tmp/${TAG}-wt-orphan-vendor-target-vendor"
CLEANUP_TARGETS+=("$ORPHAN_VENDOR")
mkdir -p "$ORPHAN_VENDOR"
out="$(cd "$MAIN" && "$WT" clean orphan-vendor)"
assert_contains "$out" "Removed vendor target dir: ${ORPHAN_VENDOR}" "orphan vendor target clean"
[[ ! -e "$ORPHAN_VENDOR" ]] || fail "orphan vendor target should be removed"

# 6. Merge branch into origin/main (and push branch to origin); clean deletes local branch,
#    prints git push origin --delete, and does not touch remote branch.
WT_MERGED="${TMP_ROOT}/${TAG}-wt-merged"
TARGET_MERGED="/var/tmp/${TAG}-wt-merged-target"
VENDOR_TARGET_MERGED="${TARGET_MERGED}-vendor"
CLEANUP_TARGETS+=("$TARGET_MERGED" "$VENDOR_TARGET_MERGED")
(cd "$MAIN" && RMUXAI_SEED_TARGET="$SEED" "$WT" start merged) >/dev/null
printf 'merged\n' > "${WT_MERGED}/merged.txt"
git -C "$WT_MERGED" add merged.txt
git -C "$WT_MERGED" commit -q -m "merged commit"
git -C "$WT_MERGED" push -q origin merged
git -C "$MAIN" merge -q --ff-only merged
git -C "$MAIN" push -q origin main
git -C "$MAIN" fetch -q origin

out="$(cd "$MAIN" && "$WT" clean merged)"
assert_contains "$out" "Removed worktree: ${WT_MERGED}" "merged clean worktree"
assert_contains "$out" "Deleted merged branch: merged" "merged branch deleted"
assert_contains "$out" "git push origin --delete merged" "remote delete hint"
assert_contains "$out" "Removed target dir: ${TARGET_MERGED}" "merged clean target"
[[ ! -e "$WT_MERGED" ]] || fail "merged worktree should be removed"
[[ ! -e "$TARGET_MERGED" ]] || fail "merged target should be removed"
if git -C "$MAIN" show-ref --verify --quiet "refs/heads/merged"; then
    fail "merged local branch should be deleted"
fi
git -C "$ORIGIN" show-ref --verify --quiet "refs/heads/merged" || fail "remote branch must not be touched"

# 7. Clean cold worktree from inside itself.
out="$(cd "${TMP_ROOT}/${TAG}-wt-cold" && "$WT" clean cold)"
assert_contains "$out" "Removed worktree:" "self-clean worktree"
assert_contains "$out" "Deleted merged branch: cold" "cold branch at origin/main deleted"

# 8. clean on main (with no worktree AND with a <repo>-wt-main worktree on main)
#    must NEVER delete main.
out="$(cd "$MAIN" && "$WT" clean main)"
assert_contains "$out" "Kept protected branch main" "clean main (no worktree) keeps main"
git -C "$MAIN" show-ref --verify --quiet "refs/heads/main" || fail "main branch must not be touched"

WT_MAIN="${TMP_ROOT}/${TAG}-wt-main"
git -C "$MAIN" checkout -q --detach HEAD
git -C "$MAIN" worktree add -q "$WT_MAIN" main
out="$(cd "$MAIN" && "$WT" clean main)"
assert_contains "$out" "Removed worktree: ${WT_MAIN}" "wt-main worktree removed"
assert_contains "$out" "Kept protected branch main" "clean main (with wt-main on main) keeps main"
git -C "$MAIN" show-ref --verify --quiet "refs/heads/main" || fail "main branch must not be deleted even via wt-main"
git -C "$MAIN" checkout -q main

# 9. clean when worktree is on detached HEAD (not branch <name>) must keep branch <name>.
WT_DETACHED="${TMP_ROOT}/${TAG}-wt-detached"
TARGET_DETACHED="/var/tmp/${TAG}-wt-detached-target"
CLEANUP_TARGETS+=("$TARGET_DETACHED")
(cd "$MAIN" && RMUXAI_SEED_TARGET="${TMP_ROOT}/no-such-seed" "$WT" start detached) >/dev/null
git -C "$WT_DETACHED" checkout -q --detach HEAD
out="$(cd "$MAIN" && "$WT" clean detached)"
assert_contains "$out" "Removed worktree: ${WT_DETACHED}" "detached worktree removed"
assert_contains "$out" "Kept branch detached" "branch kept when worktree not on it"
git -C "$MAIN" show-ref --verify --quiet "refs/heads/detached" || fail "branch detached should be kept"

# 10. Seeded Cargo rebuild: after start + cargo test --no-run, no test executable
#     contains the seed target's or the main checkout's path.
if command -v cargo >/dev/null 2>&1; then
    CARGO_ORIGIN="${TMP_ROOT}/cargo-origin.git"
    CARGO_MAIN="${TMP_ROOT}/${TAG}-rs"
    CARGO_SEED="${TMP_ROOT}/cargo-seed-target"
    TARGET_SEEDED="/var/tmp/${TAG}-rs-wt-seeded-target"
    CLEANUP_TARGETS+=("$TARGET_SEEDED")

    git init -q --bare -b main "$CARGO_ORIGIN"
    git init -q -b main "$CARGO_MAIN"
    git -C "$CARGO_MAIN" config user.name "Test User"
    git -C "$CARGO_MAIN" config user.email "noreply@example.com"
    git -C "$CARGO_MAIN" remote add origin "$CARGO_ORIGIN"
    mkdir -p "${CARGO_MAIN}/src" "${CARGO_MAIN}/tests"
    cat > "${CARGO_MAIN}/Cargo.toml" <<'EOF'
[package]
name = "seeddemo"
version = "0.1.0"
edition = "2021"
EOF
    cat > "${CARGO_MAIN}/src/lib.rs" <<'EOF'
pub const MANIFEST_DIR: &str = env!("CARGO_MANIFEST_DIR");

#[test]
fn manifest_dir_present() {
    assert!(!MANIFEST_DIR.is_empty());
}
EOF
    cat > "${CARGO_MAIN}/src/main.rs" <<'EOF'
fn main() {
    println!("{}", env!("CARGO_MANIFEST_DIR"));
}
EOF
    cat > "${CARGO_MAIN}/tests/paths.rs" <<'EOF'
#[test]
fn baked_paths_exist() {
    let manifest = env!("CARGO_MANIFEST_DIR");
    let tmpdir = env!("CARGO_TARGET_TMPDIR");
    let bin = env!("CARGO_BIN_EXE_seeddemo");
    assert!(!manifest.is_empty() && !tmpdir.is_empty() && !bin.is_empty());
}
EOF
    git -C "$CARGO_MAIN" add Cargo.toml src/lib.rs src/main.rs tests/paths.rs
    git -C "$CARGO_MAIN" commit -q -m "initial rust crate"
    (cd "$CARGO_MAIN" && CARGO_TARGET_DIR="$CARGO_SEED" cargo test --no-run --offline -q)
    git -C "$CARGO_MAIN" add Cargo.lock
    git -C "$CARGO_MAIN" commit -q -m "add Cargo.lock"
    git -C "$CARGO_MAIN" push -q -u origin main

    (cd "$CARGO_MAIN" && RMUXAI_SEED_TARGET="$CARGO_SEED" "$WT" start seeded) >/dev/null
    WT_SEEDED="${TMP_ROOT}/${TAG}-rs-wt-seeded"

    json_out="$(cd "$WT_SEEDED" && CARGO_TARGET_DIR="$TARGET_SEEDED" cargo test --no-run --offline --message-format=json 2>/dev/null)"
    exe_count=0
    while IFS= read -r exe; do
        [[ -n "$exe" && -f "$exe" ]] || continue
        exe_count=$((exe_count + 1))
        if grep -a -F -q "$CARGO_SEED" "$exe"; then
            fail "test executable $exe still contains seed target path $CARGO_SEED"
        fi
        # Match main checkout path not followed by '-wt-seeded' (catches exact CARGO_MANIFEST_DIR too).
        if tr '\000' '\n' < "$exe" | grep -a -F "$CARGO_MAIN" | grep -a -F -v "$WT_SEEDED" | grep -q .; then
            fail "test executable $exe still contains main checkout path $CARGO_MAIN"
        fi
    done < <(printf '%s\n' "$json_out" | grep -o '"executable":"[^"]*"' | sed 's/^"executable":"//; s/"$//')
    [[ $exe_count -ge 2 ]] || fail "expected at least 2 test executables from cargo test --no-run, got $exe_count"

    (cd "$CARGO_MAIN" && "$WT" clean seeded) >/dev/null
fi

# 11. Invalid names rejected.
for bad in "" "-bad" ".hidden" "a/b" "a..b" "foo.lock"; do
    if (cd "$MAIN" && "$WT" start "$bad") >/dev/null 2>&1; then
        fail "expected invalid name '$bad' to fail"
    fi
done

printf 'test-wt.sh: all checks passed\n'
