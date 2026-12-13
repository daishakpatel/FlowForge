#!/usr/bin/env bash
# demo-failure.sh (task 09.02): the incident loop on the running full stack. A market-data-demo run
# starts; once its processor check has passed, the processor container is paused (a hung consumer
# the health check missed), so wait_for_catchup fails, the run's ai_investigation task asks ai-ops
# (mock mode) for a report, and its proposals wait for an operator in the approval inbox. The script
# checks the run ends NEEDS_ATTENTION with a completed report and a pending approval, prints where to
# approve it, and always resumes the processor. Exits non-zero if any step fails.
# Needs: make stack-up STACK=full (or make demo, which runs this), then seed.sh.
# shellcheck source=scripts/demo/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

processor="$("${compose[@]}" ps -q processor)"
[ -n "$processor" ] || fail "the processor container is not running (start the full stack first)"
resume() { docker unpause "$processor" >/dev/null 2>&1 || true; }
trap resume EXIT
resume # a paused processor left by an interrupted earlier run

step "failure scenario: run market-data-demo, then stall the processor"
run="$(start_run market-data-demo)"
echo "run $run"
# Tight poll and a direct docker pause, as in market-data.sh: the batch drains in seconds, so a slow
# pause would let the run succeed.
deadline=$((SECONDS + 120))
until [ "$(task_status "$run" ensure_processor 2>/dev/null)" = SUCCEEDED ]; do
  ((SECONDS < deadline)) || fail "timed out waiting for ensure_processor to succeed"
  sleep 0.2
done
docker pause "$processor" >/dev/null
echo "processor paused: wait_for_catchup fails after its retries, then the AI investigates"

status="$(wait_run "$run" 420)"
tasks "$run"
[ "$status" = NEEDS_ATTENTION ] || fail "run $run ended $status, want NEEDS_ATTENTION"

step "the AI report and its approval requests"
report_ok() { [ "$(api GET "/api/v1/investigations?run_id=$run" | json 'd["items"][0]["status"] if d["items"] else ""')" = completed ]; }
wait_for 120 "a completed AI report" report_ok
report="$(api GET "/api/v1/investigations?run_id=$run" | json 'd["items"][0]["id"]')"
pending() { [ "$(api GET "/api/v1/approvals?run_id=$run&status=PENDING" | json 'len(d["items"])')" -gt 0 ]; }
wait_for 60 "a pending approval" pending
api GET "/api/v1/approvals?run_id=$run&status=PENDING" |
  json "'\n'.join('  %s  %-14s risk %-6s %s' % (a['id'], a['action_type'], a['risk'], json.dumps(a['proposal'])[:100]) for a in d['items'])"

resume
echo
echo "The run is waiting for a decision. Review the evidence and approve or reject the proposal:"
echo "  AI report:       $web_url/ai/reports/$report"
echo "  approval inbox:  $web_url/ai"
echo "  the run:         $web_url/runs/$run"
echo "(sign in to the dashboard with the API key in FF_API_KEY; the Compose dev admin key by default)"
