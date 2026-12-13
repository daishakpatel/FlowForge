#!/usr/bin/env bash
# fresh-clone-check.sh (task 09.02): a new clone builds and passes its tests with nothing but the
# documented tools (Go, Docker, make): clone, then make dev-up test in the clone. Run by the nightly
# workflow. The clone and its dev containers are removed afterwards.
#   FF_CLONE_URL  what to clone (default: this checkout)
#   FF_CLONE_REF  the commit or branch to check out (default: this checkout's HEAD)
# The clone runs as its own Compose project, so cleanup removes only its containers and volumes; it
# still needs the dev ports, so stop a stack running from another checkout first (make dev-down).
set -euo pipefail
export COMPOSE_PROJECT_NAME=flowforge-clone-check
here="$(cd "$(dirname "$0")/../.." && pwd)"
src="${FF_CLONE_URL:-$here}"
ref="${FF_CLONE_REF:-$(git -C "$here" rev-parse HEAD)}"
dir="$(mktemp -d "${TMPDIR:-/tmp}/flowforge-clone.XXXXXX")"
cleanup() {
  (cd "$dir/flowforge" && docker compose --profile '*' down -v) >/dev/null 2>&1 || true
  rm -rf "$dir" # created by mktemp above
}
trap cleanup EXIT

git clone --quiet --no-local "$src" "$dir/flowforge"
git -C "$dir/flowforge" checkout --quiet "$ref"
echo "fresh clone of $src at $(git -C "$dir/flowforge" rev-parse --short HEAD) in $dir/flowforge"
make -C "$dir/flowforge" dev-up test
echo "OK: a fresh clone passes make dev-up test"
