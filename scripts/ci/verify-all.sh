#!/usr/bin/env bash
# verify-all (task 10.01): the release's full regression. Runs each make target given, one after
# the other, its output into tmp/verify-all/<target>.log, and writes tmp/verify-all/summary.md, a
# table of each target's result and duration. A failing target does not stop the run, so one pass
# shows every failure; the script exits 1 if any failed.
# Usage: verify-all.sh target ...   (make verify-all passes VERIFY_STEPS)
set -uo pipefail

cd "$(dirname "$0")/../.." || exit 2
[[ $# -gt 0 ]] || { echo "usage: $0 target ..." >&2; exit 2; }
out=tmp/verify-all
mkdir -p "$out"
summary="$out/summary.md"

mmss() { printf '%dm%02ds' $(($1 / 60)) $(($1 % 60)); }

{
  echo "# make verify-all"
  echo
  echo "Commit $(git rev-parse --short HEAD)$(git diff --quiet HEAD -- || echo ' with uncommitted changes'), started $(date -u +%Y-%m-%dT%H:%M:%SZ)."
  echo
  echo "| Step | Result | Duration |"
  echo "|---|---|---|"
} >"$summary"

failed=()
begin=$SECONDS
for step in "$@"; do
  start=$SECONDS
  echo "== make $step"
  if make --no-print-directory "$step" >"$out/$step.log" 2>&1; then
    result=PASS
  else
    result=FAIL
    failed+=("$step")
    tail -n 25 "$out/$step.log"
  fi
  took=$((SECONDS - start))
  echo "$result make $step ($(mmss "$took"))"
  echo "| \`make $step\` | $result | $(mmss "$took") |" >>"$summary"
done

{
  echo
  echo "Total $(mmss $((SECONDS - begin))); ${#failed[@]} of $# failed${failed[*]:+: ${failed[*]}}."
} >>"$summary"
echo
cat "$summary"
[[ ${#failed[@]} -eq 0 ]]
