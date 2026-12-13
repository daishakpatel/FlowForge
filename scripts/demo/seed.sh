#!/usr/bin/env bash
# seed.sh (task 09.02): registers the demo's workflow definitions with the running API, each only if
# no version of it exists yet, so running it again changes nothing. YAML goes through flowforgectl.
# Needs the API up (make stack-up STACK=core, or make demo) and Go for flowforgectl.
# shellcheck source=scripts/demo/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

mkdir -p bin
go build -o bin/flowforgectl ./cmd/flowforgectl

for f in workflows/market-data-hourly.yaml workflows/market-data-demo.yaml workflows/market-data-replay.yaml; do
  name="$(sed -n 's/^name: *//p' "$f" | head -1)"
  [ -n "$name" ] || fail "$f has no top-level name"
  if api GET "/api/v1/workflows/by-name/$name" >/dev/null 2>&1; then
    echo "workflow $name: already registered"
  else
    bin/flowforgectl workflows create -f "$f" >/dev/null
    echo "workflow $name: registered"
  fi
done
