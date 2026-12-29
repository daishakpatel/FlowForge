#!/usr/bin/env bash
# check-mermaid.sh (task 09.05; make docs-mermaid): every ```mermaid block in README.md and docs/
# renders with mermaid-cli (mmdc), the renderer GitHub's is built on. The blocks are extracted to
# tmp/mermaid/<file>--<n>.mmd and rendered in one container (pinned in docs/decisions/versions.md);
# a block that does not parse fails the check with its file and number.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

MERMAID_IMAGE="${MERMAID_IMAGE:-minlag/mermaid-cli:12.0.1@sha256:18938e53497376d524e04b1fc0bf7b6d61a491ce9ff7032bb2855d57155acb10}"
out=tmp/mermaid
rm -rf "$out" && mkdir -p "$out"

n=0
while IFS= read -r f; do
  awk -v base="$out/$(echo "$f" | tr '/' '_')" '
    /^```mermaid[[:space:]]*$/ { inside = 1; i++; file = base "--" i ".mmd"; next }
    inside && /^```[[:space:]]*$/ { inside = 0; close(file); next }
    inside { print > file }
  ' "$f"
done < <(git ls-files --cached --others --exclude-standard 'README.md' 'docs/*.md')
n="$(find "$out" -name '*.mmd' | wc -l | tr -d ' ')"
[ "$n" -gt 0 ] || { echo "check-mermaid: no mermaid blocks found" >&2; exit 1; }

# The image runs as a non-root user; the output directory must be writable by it.
chmod 0777 "$out"
docker run --rm -v "$PWD/$out:/data" --entrypoint sh "$MERMAID_IMAGE" -c '
  failed=0
  for f in /data/*.mmd; do
    # -p: the puppeteer config of the image entrypoint (its Chromium, sandbox flags), lost with --entrypoint
    if ! mmdc -p /puppeteer-config.json --quiet -i "$f" -o "${f%.mmd}.svg" >"${f%.mmd}.log" 2>&1; then
      echo "FAIL ${f#/data/}"; sed -n 1,8p "${f%.mmd}.log"; failed=$((failed + 1))
    fi
  done
  exit "$failed"
' || { echo "check-mermaid: some of the $n blocks do not render (sources in $out)" >&2; exit 1; }
echo "check-mermaid: all $n blocks render"
