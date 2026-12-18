#!/usr/bin/env bash
# Worktree lifecycle helper: create/seed a worktree with its own Cargo target
# directory, and clean it up safely when done.
#
# Usage:
#   scripts/wt.sh start <name> [<base>]
#   scripts/wt.sh clean <name> [--force]
#
# Environment:
#   RMUXAI_SEED_TARGET   Optional seed Cargo target directory to copy with
#                        reflinks (default: /var/tmp/<main-repo>-target).

set -euo pipefail

usage() {
    cat >&2 <<'EOF'
Usage:
  scripts/wt.sh start <name> [<base>]
  scripts/wt.sh clean <name> [--force]

Commands:
  start   Create <parent>/<repo>-wt-<name> on new branch <name> from <base>
          (default: origin/main, after git fetch), seed /var/tmp/<repo>-wt-<name>-target
          (and -target-vendor when present) via reflinks if a seed target exists,
          and print cd/export lines.
  clean   Remove the worktree (refusing uncommitted changes unless --force),
          delete branch <name> only if merged into origin/main, and remove
          /var/tmp/<repo>-wt-<name>-target (and -target-vendor if present).
EOF
}

die() {
    printf 'wt.sh: error: %s\n' "$*" >&2
    exit 1
}

validate_name() {
    local name="$1"
    if [[ -z "$name" ]]; then
        die "worktree name must not be empty"
    fi
    if [[ ! "$name" =~ ^[A-Za-z0-9][A-Za-z0-9._-]*$ ]]; then
        die "invalid worktree name '$name': use letters, digits, '.', '_' and '-', starting with a letter or digit (no '/')"
    fi
    if [[ "$name" == *..* || "$name" == *. || "$name" == *.lock ]]; then
        die "invalid worktree name '$name': must not contain '..', end with '.', or end with '.lock'"
    fi
}

shell_quote() {
    printf '%q' "$1"
}

resolve_main_checkout() {
    if ! git rev-parse --is-inside-work-tree >/dev/null 2>&1; then
        die "must be run inside a git checkout or one of its worktrees"
    fi
    local first_line second_line
    {
        IFS= read -r first_line || true
        IFS= read -r second_line || true
    } < <(git worktree list --porcelain)
    if [[ "$first_line" != "worktree "* ]]; then
        die "could not determine main checkout from git worktree list"
    fi
    if [[ "$second_line" == "bare" ]]; then
        die "main repository is bare; expected a non-bare main checkout"
    fi
    local main_dir="${first_line#worktree }"
    if [[ ! -d "$main_dir" ]]; then
        die "main checkout directory does not exist: $main_dir"
    fi
    printf '%s\n' "$main_dir"
}

is_registered_worktree() {
    local main_dir="$1"
    local wt_dir="$2"
    local line wt_real=""
    if [[ -d "$wt_dir" ]]; then
        wt_real="$(cd "$wt_dir" && pwd -P)"
    fi
    while IFS= read -r line; do
        if [[ "$line" == "worktree "* ]]; then
            local p="${line#worktree }"
            if [[ "$p" == "$wt_dir" ]]; then
                return 0
            fi
            if [[ -n "$wt_real" && -d "$p" ]]; then
                local p_real
                p_real="$(cd "$p" && pwd -P)"
                if [[ "$p_real" == "$wt_real" ]]; then
                    return 0
                fi
            fi
        fi
    done < <(git -C "$main_dir" worktree list --porcelain)
    return 1
}

is_protected_branch() {
    local main_dir="$1"
    local name="$2"
    local main_branch=""
    main_branch="$(git -C "$main_dir" symbolic-ref --quiet --short HEAD 2>/dev/null || true)"
    if [[ -n "$main_branch" && "$name" == "$main_branch" ]]; then
        return 0
    fi
    local origin_head=""
    origin_head="$(git -C "$main_dir" symbolic-ref --quiet --short refs/remotes/origin/HEAD 2>/dev/null || true)"
    if [[ -n "$origin_head" ]]; then
        local default_br="${origin_head#origin/}"
        if [[ "$name" == "$default_br" ]]; then
            return 0
        fi
    else
        if [[ "$name" == "main" || "$name" == "master" ]]; then
            return 0
        fi
    fi
    return 1
}

copy_reflink_tree() {
    local src="$1"
    local dst="$2"
    if [[ "$(uname -s)" == "Darwin" ]]; then
        local err_file
        err_file="$(mktemp /tmp/wt-cp-err.XXXXXX)"
        if cp -a -c -- "$src" "$dst" 2>"$err_file"; then
            rm -f -- "$err_file"
            return 0
        fi
        printf 'wt.sh: clone copy (cp -a -c) failed, falling back to plain copy:\n' >&2
        cat "$err_file" >&2
        rm -f -- "$err_file"
        rm -rf -- "$dst"
        cp -a -- "$src" "$dst"
    else
        cp -a --reflink=auto -- "$src" "$dst"
    fi
}

cmd_start() {
    if [[ $# -lt 1 || $# -gt 2 ]]; then
        usage
        exit 2
    fi
    local name="$1"
    local base_given=0
    local base="origin/main"
    if [[ $# -eq 2 ]]; then
        base="$2"
        base_given=1
    fi
    if [[ "$name" == -* ]]; then
        usage
        exit 2
    fi
    validate_name "$name"
    if [[ -z "$base" || "$base" == -* ]]; then
        die "invalid base ref: '$base'"
    fi

    local main_dir repo_name parent_dir wt_folder wt_dir target_dir vendor_target_dir
    main_dir="$(resolve_main_checkout)"
    repo_name="$(basename "$main_dir")"
    parent_dir="$(dirname "$main_dir")"
    wt_folder="${repo_name}-wt-${name}"
    wt_dir="${parent_dir}/${wt_folder}"
    target_dir="/var/tmp/${wt_folder}-target"
    vendor_target_dir="${target_dir}-vendor"

    if git -C "$main_dir" show-ref --verify --quiet "refs/heads/${name}"; then
        die "branch '${name}' already exists"
    fi
    if [[ -e "$wt_dir" ]] || is_registered_worktree "$main_dir" "$wt_dir"; then
        die "worktree already exists: ${wt_dir}"
    fi
    if [[ -e "$target_dir" ]]; then
        die "target directory already exists: ${target_dir}"
    fi
    if [[ -e "$vendor_target_dir" ]]; then
        die "vendor target directory already exists: ${vendor_target_dir}"
    fi

    if [[ $base_given -eq 0 ]]; then
        git -C "$main_dir" fetch origin
    elif [[ "$base" == origin/* ]]; then
        git -C "$main_dir" fetch origin
    fi

    if ! git -C "$main_dir" rev-parse --verify --quiet "${base}^{commit}" >/dev/null; then
        die "base ref '${base}' does not resolve to a commit"
    fi

    # Seed before worktree add so a failed seed leaves no worktree or branch behind.
    local seed="${RMUXAI_SEED_TARGET:-/var/tmp/${repo_name}-target}"
    local vendor_seed="${seed}-vendor"
    local seeded=0 vendor_seeded=0
    if [[ -d "$seed" ]]; then
        local seed_real
        seed_real="$(cd "$seed" && pwd -P)"
        if ! copy_reflink_tree "$seed_real" "$target_dir"; then
            rm -rf -- "$target_dir"
            die "failed to seed target directory ${target_dir} from ${seed}"
        fi
        seeded=1
    fi
    if [[ -d "$vendor_seed" ]]; then
        local vendor_seed_real
        vendor_seed_real="$(cd "$vendor_seed" && pwd -P)"
        if ! copy_reflink_tree "$vendor_seed_real" "$vendor_target_dir"; then
            rm -rf -- "$vendor_target_dir"
            if [[ $seeded -eq 1 && "$target_dir" == /var/tmp/*"-wt-${name}-target" ]]; then
                rm -rf -- "$target_dir"
            fi
            die "failed to seed vendor target directory ${vendor_target_dir} from ${vendor_seed}"
        fi
        vendor_seeded=1
    fi

    if ! git -C "$main_dir" worktree add -b "$name" -- "$wt_dir" "$base"; then
        if [[ $seeded -eq 1 && "$target_dir" == /var/tmp/*"-wt-${name}-target" ]]; then
            rm -rf -- "$target_dir"
        fi
        if [[ $vendor_seeded -eq 1 && "$vendor_target_dir" == /var/tmp/*"-wt-${name}-target-vendor" ]]; then
            rm -rf -- "$vendor_target_dir"
        fi
        die "git worktree add failed for ${wt_dir}"
    fi

    if [[ $seeded -eq 1 ]]; then
        # Touch every tracked file so Cargo rebuilds all workspace crates (reusing
        # only third-party deps) instead of keeping path-baked env!() / dep-info
        # references to the seed checkout or seed target dir.
        if git -C "$wt_dir" ls-files | grep -q .; then
            (cd "$wt_dir" && git ls-files -z | xargs -0 touch -h --)
        fi
        printf 'Seeded target dir from %s\n' "$seed"
    else
        printf 'No seed target at %s; worktree will start with a cold build.\n' "$seed"
    fi
    if [[ $vendor_seeded -eq 1 ]]; then
        printf 'Seeded vendor target dir from %s\n' "$vendor_seed"
    fi

    printf 'cd %s\n' "$(shell_quote "$wt_dir")"
    printf 'export CARGO_TARGET_DIR=%s\n' "$(shell_quote "$target_dir")"
}

cmd_clean() {
    local name=""
    local force=0
    while [[ $# -gt 0 ]]; do
        case "$1" in
            --force)
                force=1
                shift
                ;;
            -h|--help)
                usage
                exit 0
                ;;
            -*)
                die "unknown flag: $1"
                ;;
            *)
                if [[ -n "$name" ]]; then
                    usage
                    exit 2
                fi
                name="$1"
                shift
                ;;
        esac
    done
    if [[ -z "$name" ]]; then
        usage
        exit 2
    fi
    validate_name "$name"

    local main_dir repo_name parent_dir wt_folder wt_dir target_dir vendor_target_dir
    main_dir="$(resolve_main_checkout)"
    repo_name="$(basename "$main_dir")"
    parent_dir="$(dirname "$main_dir")"
    wt_folder="${repo_name}-wt-${name}"
    wt_dir="${parent_dir}/${wt_folder}"
    target_dir="/var/tmp/${wt_folder}-target"
    vendor_target_dir="${target_dir}-vendor"

    local has_wt=0 has_branch=0 has_target=0 has_vendor_target=0
    if is_registered_worktree "$main_dir" "$wt_dir"; then
        has_wt=1
    elif [[ -e "$wt_dir" ]]; then
        die "path exists but is not a registered git worktree: ${wt_dir}"
    fi
    if git -C "$main_dir" show-ref --verify --quiet "refs/heads/${name}"; then
        has_branch=1
    fi
    if [[ -e "$target_dir" ]]; then
        has_target=1
    fi
    if [[ -e "$vendor_target_dir" ]]; then
        has_vendor_target=1
    fi
    if [[ $has_wt -eq 0 && $has_branch -eq 0 && $has_target -eq 0 && $has_vendor_target -eq 0 ]]; then
        die "nothing found to clean for '${name}' (no worktree ${wt_dir}, branch ${name}, target ${target_dir}, or vendor target ${vendor_target_dir})"
    fi

    local wt_checked_out_branch=""
    if [[ $has_wt -eq 1 ]]; then
        if [[ -d "$wt_dir" ]]; then
            wt_checked_out_branch="$(git -C "$wt_dir" symbolic-ref --quiet HEAD 2>/dev/null || true)"
            if [[ $force -eq 0 && -n "$(git -C "$wt_dir" status --porcelain)" ]]; then
                die "worktree ${wt_dir} has uncommitted changes (commit/stash them or pass --force)"
            fi
        fi
        if [[ $force -eq 1 ]]; then
            git -C "$main_dir" worktree remove --force -- "$wt_dir"
        else
            git -C "$main_dir" worktree remove -- "$wt_dir"
        fi
        printf 'Removed worktree: %s\n' "$wt_dir"
    else
        printf 'Worktree already absent: %s\n' "$wt_dir"
    fi

    if [[ $has_branch -eq 1 ]]; then
        if is_protected_branch "$main_dir" "$name"; then
            printf 'Kept protected branch %s.\n' "$name"
        elif [[ $has_wt -eq 0 ]]; then
            printf 'Kept branch %s (worktree %s did not exist).\n' "$name" "$wt_dir"
        elif [[ "$wt_checked_out_branch" != "refs/heads/${name}" ]]; then
            printf 'Kept branch %s (worktree was not on branch %s).\n' "$name" "$name"
        elif git -C "$main_dir" show-ref --verify --quiet "refs/remotes/origin/main"; then
            if ! git -C "$main_dir" merge-base --is-ancestor "refs/heads/${name}" "refs/remotes/origin/main"; then
                printf 'Kept branch %s (not merged into origin/main).\n' "$name"
            elif git -C "$main_dir" branch -d -- "$name" >/dev/null 2>&1; then
                printf 'Deleted merged branch: %s\n' "$name"
                printf 'Remote branch not touched; delete if pushed: git push origin --delete %s\n' "$(shell_quote "$name")"
            else
                printf 'Kept branch %s (not merged into current HEAD).\n' "$name"
            fi
        else
            if git -C "$main_dir" branch -d -- "$name" >/dev/null 2>&1; then
                printf 'Deleted merged branch: %s\n' "$name"
                printf 'Remote branch not touched; delete if pushed: git push origin --delete %s\n' "$(shell_quote "$name")"
            else
                printf 'Kept branch %s (not merged).\n' "$name"
            fi
        fi
    else
        printf 'Branch already absent: %s\n' "$name"
    fi

    if [[ $has_target -eq 1 ]]; then
        if [[ "$target_dir" != /var/tmp/*"-wt-${name}-target" ]]; then
            die "refusing to remove unexpected target path: ${target_dir}"
        fi
        rm -rf -- "$target_dir"
        printf 'Removed target dir: %s\n' "$target_dir"
    else
        printf 'Target dir already absent: %s\n' "$target_dir"
    fi

    if [[ $has_vendor_target -eq 1 ]]; then
        if [[ "$vendor_target_dir" != /var/tmp/*"-wt-${name}-target-vendor" ]]; then
            die "refusing to remove unexpected vendor target path: ${vendor_target_dir}"
        fi
        rm -rf -- "$vendor_target_dir"
        printf 'Removed vendor target dir: %s\n' "$vendor_target_dir"
    fi
}

main() {
    if [[ $# -lt 1 ]]; then
        usage
        exit 2
    fi
    local sub="$1"
    shift
    case "$sub" in
        start) cmd_start "$@" ;;
        clean) cmd_clean "$@" ;;
        -h|--help|help) usage; exit 0 ;;
        *)
            printf 'wt.sh: unknown command: %s\n' "$sub" >&2
            usage
            exit 2
            ;;
    esac
}

main "$@"
