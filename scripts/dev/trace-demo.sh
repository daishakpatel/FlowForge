#!/usr/bin/env bash
# trace-demo.sh: one workflow run, one trace in Jaeger (task 08.01; make trace-demo).
#
# Needs the Compose stack with Jaeger:
#   docker compose --profile full --profile observability up -d --build
# It registers a small workflow whose first task fails, so the AI investigation task runs too,
# starts a run with a traceparent of its own choosing, waits for the run to end, then asks
# Jaeger which services the run's trace holds and prints its URL. It exits non-zero when the
# trace lacks flowforge-api, flowforge-worker or aiops.
#   FF_API_URL   the API (default http://127.0.0.1:8080)
#   FF_API_KEY   an operator or admin key (default: Compose's dev-only bootstrap admin key)
#   JAEGER_URL   Jaeger's UI and query API (default http://127.0.0.1:16686)
set -euo pipefail

api="${FF_API_URL:-http://127.0.0.1:8080}"
key="${FF_API_KEY:-${FF_ADMIN_BOOTSTRAP_KEY:-ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc}}" # dev-only
jaeger="${JAEGER_URL:-http://127.0.0.1:16686}"

json() { python3 -c "import json,sys; print(json.load(sys.stdin)$1)"; }
call() { # method path [body] [extra header]
  curl -fsS -X "$1" "$api$2" -H "Authorization: Bearer $key" -H 'Content-Type: application/json' \
    ${4:+-H "$4"} ${3:+--data "$3"}
}

curl -fsS "$api/readyz" >/dev/null || { echo "the API at $api is not ready; start the Compose stack first" >&2; exit 1; }
curl -fsS "$jaeger/" >/dev/null || { echo "Jaeger at $jaeger is not up; add --profile observability" >&2; exit 1; }

workflow='{"name": "trace-demo", "on_failure": "fail", "tasks": [
  {"id": "step", "type": "fail", "config": {"code": "DEMO_FAILURE", "message": "the trace demo fails on purpose"},
   "retry": {"max_attempts": 1}},
  {"id": "ai_investigation", "type": "AI_INVESTIGATION", "depends_on": ["step"], "run_if": "on_failure",
   "timeout_seconds": 120, "config": {"question": "Why did the trace demo fail?"}, "retry": {"max_attempts": 1}}]}'
wf_id="$(call POST /api/v1/workflows "$workflow" | json '["id"]')"

trace_id="$(python3 -c 'import secrets; print(secrets.token_hex(16))')"
run_id="$(call POST "/api/v1/workflows/$wf_id/runs" '{}' "traceparent: 00-$trace_id-$(python3 -c 'import secrets; print(secrets.token_hex(8))')-01" | json '["id"]')"
echo "run $run_id in trace $trace_id"

for _ in $(seq 1 120); do
  status="$(call GET "/api/v1/runs/$run_id" | json '["status"]')"
  case "$status" in SUCCEEDED|FAILED|CANCELLED|NEEDS_ATTENTION) break ;; esac
  sleep 1
done
echo "run status: $status"

services=""
for _ in $(seq 1 30); do # the exporters send every 5 s
  services="$(curl -fsS "$jaeger/api/traces/$trace_id" 2>/dev/null |
    python3 -c 'import json,sys; d=json.load(sys.stdin)["data"]; print(" ".join(sorted({p["serviceName"] for t in d for p in t["processes"].values()})))' 2>/dev/null || true)"
  [[ "$services" == *flowforge-api* && "$services" == *flowforge-worker* && "$services" == *aiops* ]] && break
  sleep 2
done
echo "services in the trace: ${services:-none}"
echo "open: $jaeger/trace/$trace_id"
for want in flowforge-api flowforge-worker aiops; do
  [[ " $services " == *" $want "* ]] || { echo "the trace lacks $want (start the stack with make trace-up)" >&2; exit 1; }
done
