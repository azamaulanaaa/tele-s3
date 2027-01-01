#!/usr/bin/env bash
# Run cog bump on the host.
set -euo pipefail

BUMP_ARGS=()

# Build the arguments for cog bump.
# Add --auto unless the caller selects a version.
build_bump_args() {
  local argument
  for argument in "$@"; do
    case "$argument" in
    --auto | --version | --major | --minor | --patch)
      BUMP_ARGS=("$@")
      return 0
      ;;
    esac
  done
  BUMP_ARGS=(--auto "$@")
}

# Check the repository state before a release.
preflight() {
  local top
  if ! top="$(git rev-parse --show-toplevel 2>/dev/null)"; then
    echo "error: this directory is not a git repository." >&2
    return 1
  fi
  cd "$top"

  if [[ -n "$(git status --porcelain)" ]]; then
    echo "error: the worktree is not clean. Commit or stash the changes first." >&2
    return 1
  fi

  if ! git symbolic-ref --quiet --short HEAD >/dev/null 2>&1; then
    echo "error: HEAD is detached. Check out a branch first." >&2
    return 1
  fi

  if [[ -z "$(git config user.name || true)" ]]; then
    echo "error: git user.name is empty. Set it first." >&2
    return 1
  fi
  if [[ -z "$(git config user.email || true)" ]]; then
    echo "error: git user.email is empty. Set it first." >&2
    return 1
  fi

  if ! command -v cog >/dev/null 2>&1; then
    echo "error: cog is not on PATH. Install cocogitto first." >&2
    return 1
  fi
}

main() {
  preflight
  build_bump_args "$@"
  cog bump "${BUMP_ARGS[@]}"
}

if [[ "${BASH_SOURCE[0]}" == "$0" ]]; then
  main "$@"
fi
