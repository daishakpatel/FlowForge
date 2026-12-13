#!/usr/bin/env bash
# Task 09.01: checks the running secure profile (make secure-up). Over HTTPS with the dev CA it runs
# a workflow whose failing task makes the AI service (HTTPS, client certificate required)
# investigate, and waits for a completed report and the run in NEEDS_ATTENTION; then it checks that
# plain HTTP to the API, and a call to the AI service without a client certificate, are refused.
#   FF_ADMIN_BOOTSTRAP_KEY  an admin key (default: the Compose dev key)
set -euo pipefail
cd "$(dirname "$0")/../.."
certs=deploy/certs
api=https://127.0.0.1:8080
key="${FF_ADMIN_BOOTSTRAP_KEY:-ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc}" # dev-only
json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
call() {
  curl -fsS --cacert "$certs/ca.pem" -X "$1" "$api$2" -H "Authorization: Bearer $key" -H 'Content-Type: application/json' ${3:+-d "$3"}
}

workflow='{"name": "secure-smoke", "on_failure": "fail", "tasks": [
  {"id": "step", "type": "fail", "config": {"code": "SMOKE_FAILURE", "message": "fails on purpose"}, "retry": {"max_attempts": 1}},
  {"id": "ai_investigation", "type": "AI_INVESTIGATION", "depends_on": ["step"], "run_if": "on_failure",
   "timeout_seconds": 120, "config": {"question": "Why did the smoke test fail?"}, "retry": {"max_attempts": 1}}]}'
wf_id="$(call POST /api/v1/workflows "$workflow" | json '["id"]')"
run_id="$(call POST "/api/v1/workflows/$wf_id/runs" '{}' | json '["id"]')"
for _ in $(seq 1 90); do
  status="$(call GET "/api/v1/runs/$run_id" | json '["status"]')"
  case "$status" in NEEDS_ATTENTION | SUCCEEDED | FAILED | CANCELLED) break ;; esac
  sleep 2
done
report="$(call GET "/api/v1/investigations?run_id=$run_id" | json '["items"][0]["status"]')"
echo "run $run_id: $status; AI report: $report"
[ "$status" = NEEDS_ATTENTION ] && [ "$report" = completed ] || { echo "FAIL: want NEEDS_ATTENTION and a completed report" >&2; exit 1; }

code="$(curl -s -o /dev/null -w '%{http_code}' http://127.0.0.1:8080/readyz || true)"
[ "$code" = 400 ] || { echo "FAIL: plain HTTP to the API answered $code, want 400" >&2; exit 1; }
if curl -fsS --cacert "$certs/ca.pem" "https://127.0.0.1:${FF_DEV_AI_PORT:-8000}/healthz" >/dev/null 2>&1; then
  echo "FAIL: the AI service answered without a client certificate" >&2; exit 1
fi
curl -fsS --cacert "$certs/ca.pem" --cert "$certs/client.pem" --key "$certs/client-key.pem" \
  "https://127.0.0.1:${FF_DEV_AI_PORT:-8000}/healthz" >/dev/null
echo "OK: mTLS end to end; plain HTTP and certificate-less clients refused"
