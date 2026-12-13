# shellcheck shell=bash disable=SC2034 # web_url and compose are for the scripts that source this
# Shared by scripts/demo/{seed,demo,demo-failure}.sh (task 09.02): API calls against the Compose stack.
# Source it; it sets -euo pipefail and cds to the repository root.
#   FF_API_URL   the API (default http://127.0.0.1:8080)
#   FF_API_KEY   an admin or operator key (default: the Compose dev admin key, dev-only)
#   FF_DEV_WEB_PORT  the dashboard's published port (as in docker-compose.yml)
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/../.."

export FF_API_URL="${FF_API_URL:-http://127.0.0.1:8080}"
export FF_API_KEY="${FF_API_KEY:-${FF_ADMIN_BOOTSTRAP_KEY:-ff_devcompose27_ZGV2LW9ubHktY29tcG9zZS1hZG1pbi1rZXktMDQuMDc}}" # dev-only
web_url="http://127.0.0.1:${FF_DEV_WEB_PORT:-8088}"
compose=(docker compose --profile full)

step() { printf '\n\033[1m== %s\033[0m\n' "$*"; }
fail() { echo "FAIL: $*" >&2; exit 1; }

# api METHOD PATH [JSON]: the response body; exits non-zero on an HTTP error.
api() {
  curl -fsS --max-time 10 -X "$1" "$FF_API_URL$2" -H "Authorization: Bearer $FF_API_KEY" \
    -H 'Content-Type: application/json' ${3:+-d "$3"}
}
# json EXPR: reads JSON on stdin and prints EXPR of it (Python, the document is `d`); "" for None.
json() { python3 -c "import json, sys; d = json.load(sys.stdin); v = $1; print('' if v is None else v)"; }

# wait_for SECONDS DESCRIPTION COMMAND...: retries COMMAND every 2 s until it succeeds.
wait_for() {
  local deadline=$((SECONDS + $1)) what="$2"
  shift 2
  until "$@" >/dev/null 2>&1; do
    ((SECONDS < deadline)) || fail "timed out waiting for $what"
    sleep 2
  done
}

# start_run WORKFLOW_NAME: starts a run of the workflow's latest version; prints the run id.
start_run() {
  local wf
  wf="$(api GET "/api/v1/workflows/by-name/$1" | json 'd["id"]')"
  api POST "/api/v1/workflows/$wf/runs" '{}' | json 'd["id"]'
}

# wait_run RUN_ID SECONDS: waits for a final status (or NEEDS_ATTENTION) and prints the status it ends on.
wait_run() {
  local deadline=$((SECONDS + $2)) status
  while :; do
    status="$(api GET "/api/v1/runs/$1" | json 'd["status"]')"
    case "$status" in SUCCEEDED | FAILED | CANCELLED | NEEDS_ATTENTION) echo "$status"; return ;; esac
    ((SECONDS < deadline)) || { echo "$status"; return; }
    sleep 3
  done
}

# task_status RUN_ID TASK_ID: the task's status.
task_status() { api GET "/api/v1/runs/$1/tasks" | json "next(t['status'] for t in d['items'] if t['task_key'] == '$2')"; }

# tasks RUN_ID: one "task_key status" line per task.
tasks() { api GET "/api/v1/runs/$1/tasks" | json "'\n'.join('  %-20s %s' % (t['task_key'], t['status']) for t in d['items'])"; }
