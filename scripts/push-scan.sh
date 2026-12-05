#!/usr/bin/env bash
# Scan outgoing git changes (added lines, commit messages, added/renamed file
# paths) for personal paths, email addresses, private keys, and private regex
# patterns before pushing.
#
# Usable from any git repository.
#
# Usage:
#   scripts/push-scan.sh [--base <ref>]
#
# Environment:
#   PUSH_SCAN_PATTERNS   Path to private extended-regex patterns file
#                        (default: ~/.config/push-scan/patterns.txt).

set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage:
  scripts/push-scan.sh [--base <ref>]

Scans what a push would publish:
  - added lines in `git diff <base>...HEAD`
  - commit messages in `<base>..HEAD`
  - added or renamed file paths in `<base>...HEAD`

Default <base>: current branch upstream (@{upstream}), else origin/main.
Private patterns: $PUSH_SCAN_PATTERNS, else ~/.config/push-scan/patterns.txt
(one extended regex per line, '#' comments; matched case-insensitively).
Exit 0 if clean, 1 on any hit, 2 on usage/setup error.
EOF
}

die() {
    printf 'push-scan: error: %s\n' "$*" >&2
    exit 2
}

base=""
while [[ $# -gt 0 ]]; do
    case "$1" in
        --base)
            [[ $# -ge 2 ]] || die "--base requires a git ref"
            base="$2"
            shift 2
            ;;
        --base=*)
            base="${1#--base=}"
            shift
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            die "unknown argument: $1"
            ;;
    esac
done

if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
    die "must be run inside a git repository"
fi

if [[ -z "$base" ]]; then
    if upstream="$(git rev-parse --abbrev-ref --symbolic-full-name '@{upstream}' 2>/dev/null)"; then
        base="$upstream"
    elif git rev-parse --verify --quiet 'origin/main^{commit}' >/dev/null; then
        base="origin/main"
    else
        die "no upstream configured and origin/main not found; pass --base <ref>"
    fi
fi

if [[ "$base" == -* ]]; then
    die "invalid base ref: '$base'"
fi
if ! base_sha="$(git rev-parse --verify --quiet "${base}^{commit}")"; then
    die "base ref '${base}' does not resolve to a commit"
fi

tmp_dir="$(mktemp -d /tmp/push-scan.XXXXXX)"
cleanup() {
    rm -rf -- "$tmp_dir"
}
trap cleanup EXIT

labels_file="${tmp_dir}/labels.txt"
text_file="${tmp_dir}/text.txt"
priv_file="${tmp_dir}/private.pat"
hits_file="${tmp_dir}/hits.txt"
: > "$labels_file"
: > "$text_file"
: > "$hits_file"

# Load optional private patterns file (outside the repo).
have_private=0
if [[ -n "${PUSH_SCAN_PATTERNS+x}" && -n "${PUSH_SCAN_PATTERNS}" ]]; then
    if [[ ! -f "$PUSH_SCAN_PATTERNS" ]]; then
        die "PUSH_SCAN_PATTERNS file not found: ${PUSH_SCAN_PATTERNS}"
    fi
    patterns_path="$PUSH_SCAN_PATTERNS"
else
    patterns_path="${HOME}/.config/push-scan/patterns.txt"
fi

if [[ -f "$patterns_path" ]]; then
    sed -e 's/\r$//' -e '/^[[:space:]]*$/d' -e '/^[[:space:]]*#/d' -- "$patterns_path" > "$priv_file"
    if [[ -s "$priv_file" ]]; then
        have_private=1
    fi
else
    printf 'push-scan: warning: private patterns file %s not found; running built-in patterns only\n' "$patterns_path" >&2
fi

# 1. Added lines in git diff <base>...HEAD -> labels_file + text_file.
git -c core.quotePath=false diff -U0 --no-color --no-ext-diff "${base_sha}...HEAD" -- | awk \
    -v labels="$labels_file" -v text="$text_file" '
    /^\+\+\+ \/dev\/null$/ { file = ""; next }
    /^\+\+\+ b\// { file = substr($0, 7); next }
    /^@@ / {
        if (match($0, /\+[0-9]+/)) {
            lineno = substr($0, RSTART + 1, RLENGTH - 1) + 0
        }
        next
    }
    /^\+/ && !/^\+\+\+ / {
        if (file != "") {
            print file ":" lineno >> labels
            print substr($0, 2) >> text
            lineno++
        }
    }
'

# 2. Added or renamed file paths in <base>...HEAD.
while IFS= read -r -d '' status; do
    case "$status" in
        A*)
            IFS= read -r -d '' path || break
            printf '%s:0\n' "$path" >> "$labels_file"
            printf '%s\n' "$path" >> "$text_file"
            ;;
        R*)
            IFS= read -r -d '' _old_path || break
            IFS= read -r -d '' new_path || break
            printf '%s:0\n' "$new_path" >> "$labels_file"
            printf '%s\n' "$new_path" >> "$text_file"
            ;;
    esac
done < <(git -c core.quotePath=false diff --name-status --diff-filter=AR -z "${base_sha}...HEAD" --)

# 3. Commit messages in <base>..HEAD.
while IFS= read -r sha; do
    [[ -n "$sha" ]] || continue
    short_sha="$(git rev-parse --short "$sha")"
    while IFS= read -r line; do
        printf 'commit %s\n' "$short_sha" >> "$labels_file"
        printf '%s\n' "$line" >> "$text_file"
    done < <(git log -1 --format='%B' "$sha")
done < <(git rev-list "${base_sha}..HEAD" --)

# Helper: run grep -i -E -n -o with given args on a file, appending "<recno>\t<match>" to hits_file.
# Optional awk filter predicate (using `m` for match) excludes allowed placeholders per match.
# Distinguishes grep exit 1 (no match) from >= 2 (regex/IO error).
run_grep() {
    local target="$1"
    local exclude_mode="$2"
    shift 2
    local out_file="${tmp_dir}/grep.out"
    local rc=0
    grep -i -E -n -o "$@" -- "$target" > "$out_file" || rc=$?
    if [[ $rc -gt 1 ]]; then
        die "grep failed (exit $rc) while scanning patterns"
    fi
    if [[ $rc -eq 0 && -s "$out_file" ]]; then
        # Split only at the first ':' so matches containing ':' stay intact.
        awk -v mode="$exclude_mode" '{
            idx = index($0, ":")
            if (idx > 0) {
                rec = substr($0, 1, idx - 1)
                m = substr($0, idx + 1)
                lm = tolower(m)
                if (mode == "home" && lm == "/home/user") next
                if (mode == "email" && lm ~ /^noreply@/) next
                print rec "\t" m
            }
        }' "$out_file" >> "$hits_file"
    fi
}

if [[ -s "$text_file" ]]; then
    # Built-in 1: Linux /home/<x> (other than /home/user) and macOS user home paths.
    run_grep "$text_file" "home" -e '/(home|users)/[A-Za-z0-9._-]+'

    # Built-in 2: email addresses other than noreply@...
    run_grep "$text_file" "email" -e '[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}'

    # Built-in 3: private key headers.
    run_grep "$text_file" "" -e '-----BEGIN ([A-Z0-9 ]+)?PRIVATE KEY( BLOCK)?-----'

    # Private patterns file (case-insensitive extended regexes).
    if [[ $have_private -eq 1 ]]; then
        run_grep "$text_file" "" -f "$priv_file"
    fi
fi

if [[ ! -s "$hits_file" ]]; then
    printf 'push-scan: clean (%s..HEAD)\n' "$base"
    exit 0
fi

# Join hits back to labels, preserve record order, deduplicate identical label+match pairs,
# and strip control characters from printed output.
awk '
    NR == FNR {
        label[NR] = $0
        next
    }
    {
        idx = index($0, "\t")
        if (idx <= 0) next
        rec = substr($0, 1, idx - 1) + 0
        m = substr($0, idx + 1)
        # Strip ASCII control characters (including ESC) for safe terminal output.
        gsub(/[\000-\037\177]/, "", m)
        lbl = label[rec]
        gsub(/[\000-\037\177]/, "", lbl)
        key = rec "\t" m
        if (!(key in seen)) {
            seen[key] = 1
            order[++n] = rec
            out[n] = lbl ": " m
        }
    }
    END {
        for (i = 1; i <= n; i++) {
            print order[i] "\t" i "\t" out[i]
        }
    }
' "$labels_file" "$hits_file" | sort -n -k1,1 -k2,2 | cut -f3-

exit 1
