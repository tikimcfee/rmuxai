#!/usr/bin/env bash
# Scan outgoing git commits (added lines per commit, commit messages, author
# and committer identities, and added/renamed file paths) for personal paths,
# email addresses, private keys, and private regex patterns before pushing.
#
# Usable from any git repository.
#
# Usage:
#   scripts/push-scan.sh [--base <ref>] [--builtin-only]
#
# Environment:
#   PUSH_SCAN_PATTERNS   Path to private extended-regex patterns file
#                        (default: ~/.config/push-scan/patterns.txt).

set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage:
  scripts/push-scan.sh [--base <ref>] [--builtin-only]

Scans every commit that a push would publish (<base>..HEAD):
  - added lines in each commit (including binary files via --text / grep -a)
  - commit messages, author (%an <%ae>), and committer (%cn <%ce>)
    (exact matches to this repo's `git config user.name` and `user.email`
     are allowed for author/committer identities)
  - added or renamed file paths in each commit

Default <base>: current branch upstream (@{upstream}), else origin/main.
Private patterns: $PUSH_SCAN_PATTERNS, else ~/.config/push-scan/patterns.txt
(one extended regex per line, '#' comments; matched case-insensitively).
If the private patterns file is missing, exits 2 unless --builtin-only is given.
Exit 0 if clean, 1 on any hit, 2 on usage/setup error.
EOF
}

die() {
    printf 'push-scan: error: %s\n' "$*" >&2
    exit 2
}

base=""
builtin_only=0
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
        --builtin-only)
            builtin_only=1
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

# Load private patterns file (outside the repo), unless --builtin-only was requested.
have_private=0
if [[ $builtin_only -eq 0 ]]; then
    if [[ -n "${PUSH_SCAN_PATTERNS+x}" && -n "${PUSH_SCAN_PATTERNS}" ]]; then
        patterns_path="$PUSH_SCAN_PATTERNS"
    else
        patterns_path="${HOME}/.config/push-scan/patterns.txt"
    fi
    if [[ ! -f "$patterns_path" ]]; then
        die "private patterns file not found: ${patterns_path} (create it, set PUSH_SCAN_PATTERNS, or pass --builtin-only)"
    fi
    tr -d '\r' < "$patterns_path" | sed -e 's/[[:space:]]*$//' -e '/^[[:space:]]*$/d' -e '/^[[:space:]]*#/d' > "$priv_file"
    if [[ ! -s "$priv_file" ]]; then
        die "private patterns file has no active patterns: ${patterns_path} (add patterns or pass --builtin-only)"
    fi
    have_private=1
fi

# 1. Added lines across every commit in <base>..HEAD (not just the net diff).
#    Tracks hunks by @@ counts so lines starting with "++ " are never skipped,
#    handles diff.noprefix, diff.renames=copies, log.showRoot=false, and quoted
#    paths, scans binary files via --text, and never drops a '+' line.
git -c core.quotePath=false log --root --no-renames -p -m --no-textconv --text \
    --no-color --no-ext-diff --format= -U0 --src-prefix=a/ --dst-prefix=b/ "${base_sha}..HEAD" -- \
| tr '\000' ' ' \
| LC_ALL=C awk -v labels="$labels_file" -v text="$text_file" '
    BEGIN {
        file = "?"
        in_hunk = 0
        rem_del = 0
        rem_add = 0
        lineno = 0
    }
    in_hunk == 1 {
        c = substr($0, 1, 1)
        if (c == "+") {
            f = (file != "" ? file : "?")
            print f ":" lineno >> labels
            print substr($0, 2) >> text
            lineno++
            rem_add--
            if (rem_add <= 0 && rem_del <= 0) in_hunk = 0
            next
        }
        if (c == "-") {
            rem_del--
            if (rem_add <= 0 && rem_del <= 0) in_hunk = 0
            next
        }
        if (c == "\\") {
            next
        }
        if (c == " ") {
            lineno++
            rem_del--
            rem_add--
            if (rem_add <= 0 && rem_del <= 0) in_hunk = 0
            next
        }
        # Unexpected header line outside remaining hunk counts: exit hunk mode.
        in_hunk = 0
    }
    /^diff --git / {
        file = "?"
        in_hunk = 0
        rem_del = 0
        rem_add = 0
        next
    }
    /^\+\+\+ / {
        raw = substr($0, 5)
        if (raw == "/dev/null") {
            file = "/dev/null"
        } else if (substr(raw, 1, 3) == "\"b/" && substr(raw, length(raw), 1) == "\"") {
            file = substr(raw, 4, length(raw) - 4)
        } else if (substr(raw, 1, 2) == "b/") {
            file = substr(raw, 3)
        } else if (raw != "") {
            file = raw
        } else {
            file = "?"
        }
        next
    }
    /^@@ -[0-9]+(,[0-9]+)? \+[0-9]+(,[0-9]+)? @@/ {
        hdr = $0
        sub(/^@@ -/, "", hdr)
        sub(/ @@.*$/, "", hdr)
        split(hdr, parts, " ")
        old_part = parts[1]
        new_part = parts[2]
        sub(/^\+/, "", new_part)
        if (index(old_part, ",") > 0) {
            split(old_part, op, ",")
            rem_del = op[2] + 0
        } else {
            rem_del = 1
        }
        if (index(new_part, ",") > 0) {
            split(new_part, np, ",")
            lineno = np[1] + 0
            rem_add = np[2] + 0
        } else {
            lineno = new_part + 0
            rem_add = 1
        }
        in_hunk = (rem_del > 0 || rem_add > 0) ? 1 : 0
        next
    }
'

# 2. Added, renamed, or copied file paths across every commit in <base>..HEAD.
#    --no-renames reports renames and copies as added paths; --root covers root commits.
while IFS= read -r -d '' status; do
    case "$status" in
        A*)
            IFS= read -r -d '' path || break
            printf '%s:0\n' "$path" >> "$labels_file"
            printf '%s\n' "$path" >> "$text_file"
            ;;
    esac
done < <(git -c core.quotePath=false log --root --no-renames -m --name-status --diff-filter=A -z --format= "${base_sha}..HEAD" --)

# 3. Commit messages and author/committer identities in <base>..HEAD.
#    Exact matches to this repo's configured user.name / user.email are allowed
#    for author/committer identities because the pusher's own identity is public.
cfg_name="$(git config --get user.name 2>/dev/null || true)"
cfg_email="$(git config --get user.email 2>/dev/null || true)"

emit_identity() {
    local short_sha="$1" name="$2" email="$3"
    local name_ok=0 email_ok=0
    [[ -n "$cfg_name" && "$name" == "$cfg_name" ]] && name_ok=1
    [[ -n "$cfg_email" && "$email" == "$cfg_email" ]] && email_ok=1
    if [[ $name_ok -eq 0 && $email_ok -eq 0 ]]; then
        printf 'commit %s\n' "$short_sha" >> "$labels_file"
        printf '%s <%s>\n' "$name" "$email" >> "$text_file"
    elif [[ $name_ok -eq 0 ]]; then
        printf 'commit %s\n' "$short_sha" >> "$labels_file"
        printf '%s\n' "$name" >> "$text_file"
    elif [[ $email_ok -eq 0 ]]; then
        printf 'commit %s\n' "$short_sha" >> "$labels_file"
        printf '%s\n' "$email" >> "$text_file"
    fi
}

while IFS= read -r sha; do
    [[ -n "$sha" ]] || continue
    short_sha="$(git rev-parse --short "$sha")"
    an="" ae="" cn="" ce=""
    {
        IFS= read -r -d '' an || true
        IFS= read -r -d '' ae || true
        IFS= read -r -d '' cn || true
        IFS= read -r -d '' ce || true
    } < <(git log -1 --format='%an%x00%ae%x00%cn%x00%ce%x00' "$sha")
    emit_identity "$short_sha" "$an" "$ae"
    emit_identity "$short_sha" "$cn" "$ce"
    while IFS= read -r line; do
        printf 'commit %s\n' "$short_sha" >> "$labels_file"
        printf '%s\n' "$line" >> "$text_file"
    done < <(git log -1 --format='%B' "$sha")
done < <(git rev-list "${base_sha}..HEAD" --)

# Helper: run grep -a -i -E -n -o with given args on a file, appending
# "<recno>\t<match>" to hits_file. Optional awk filter excludes allowed
# placeholders per match. Distinguishes grep exit 1 (no match) from >= 2 (error).
run_grep() {
    local target="$1"
    local exclude_mode="$2"
    shift 2
    local out_file="${tmp_dir}/grep.out"
    local rc=0
    grep -a -i -E -n -o "$@" -- "$target" > "$out_file" || rc=$?
    if [[ $rc -gt 1 ]]; then
        die "grep failed (exit $rc) while scanning patterns"
    fi
    if [[ $rc -eq 0 && -s "$out_file" ]]; then
        # Split only at the first ':' so matches containing ':' stay intact.
        LC_ALL=C awk -v mode="$exclude_mode" '{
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

# Strip ASCII control characters (except LF and TAB) before awk for BSD awk portability.
labels_clean="${tmp_dir}/labels.clean"
hits_clean="${tmp_dir}/hits.clean"
LC_ALL=C tr -d '\000-\010\013-\037\177' < "$labels_file" | LC_ALL=C tr '\t' ' ' > "$labels_clean"
LC_ALL=C tr -d '\000-\010\013-\037\177' < "$hits_file" > "$hits_clean"

# Join hits back to labels, preserve record order, and deduplicate identical label+match pairs.
LC_ALL=C awk '
    NR == FNR {
        label[NR] = $0
        next
    }
    {
        idx = index($0, "\t")
        if (idx <= 0) next
        rec = substr($0, 1, idx - 1) + 0
        m = substr($0, idx + 1)
        gsub(/\t/, " ", m)
        lbl = label[rec]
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
' "$labels_clean" "$hits_clean" | sort -n -k1,1 -k2,2 | cut -f3-

exit 1
