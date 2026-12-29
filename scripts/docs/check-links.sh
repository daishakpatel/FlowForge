#!/usr/bin/env bash
# check-links.sh (task 09.05; make docs-links): every link in README.md and docs/ that points inside
# the repository resolves, to a file and, with a #fragment, to a heading in it. Offline: external
# URLs are not fetched (they would make the check flaky), only repository paths are checked.
# Runs lychee in Docker (pinned in docs/decisions/versions.md), so nothing needs installing.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

LYCHEE_IMAGE="${LYCHEE_IMAGE:-lycheeverse/lychee:0.25.0@sha256:8ee9f98d9812310c5b20b14b8f805df0360acce988ea3cb50fcb3a6a8505643f}"
files=()
while IFS= read -r f; do files+=("$f"); done < <(git ls-files --cached --others --exclude-standard 'README.md' 'docs/*.md')

docker run --rm -v "$PWD:/repo:ro" -w /repo "$LYCHEE_IMAGE" \
  --offline --include-fragments --no-progress --root-dir /repo "${files[@]}"
