#!/usr/bin/env bash
# demo.sh (task 09.02): FlowForge end to end in one command (make demo), unattended:
#   1. the full Compose profile, built and healthy (migrations, Kafka topics and the knowledge base
#      are one-shot jobs it waits for);
#   2. the demo workflows (seed.sh);
#   3. workflow + streaming: a market-data-hourly run publishes a batch to Kafka, the processor
#      aggregates it into TimescaleDB, and the run checks quality and succeeds;
#   4. Raft: the scheduler leader is stopped, another takes over through the Raft KV, and the old
#      one rejoins as a standby;
#   5. AI: the failure scenario (demo-failure.sh) ends at an approval waiting in the dashboard.
# Safe to run again on a running stack. Exits non-zero on the first step that fails (nightly CI).
#   FF_DEMO_SKIP_UP=1  use the stack that is already up (skip step 1)
# shellcheck source=scripts/demo/lib.sh
source "$(dirname "${BASH_SOURCE[0]}")/lib.sh"

if [ "${FF_DEMO_SKIP_UP:-}" != 1 ]; then
  step "1/5 the full stack: build the images and wait until every service is healthy"
  FF_VERSION="${FF_VERSION:-$(git describe --tags --always --dirty 2>/dev/null || echo dev)}" \
    FF_COMMIT="${FF_COMMIT:-$(git rev-parse --short HEAD 2>/dev/null || echo unknown)}" \
    "${compose[@]}" up -d --build --wait --wait-timeout 600
fi
wait_for 120 "the API" api GET /api/v1/me

step "2/5 seed the demo workflows"
scripts/demo/seed.sh

step "3/5 workflow + streaming: market-data-hourly (6000 ticks through Kafka into TimescaleDB; about 5 minutes)"
run="$(start_run market-data-hourly)"
echo "run $run  ($web_url/runs/$run)"
status="$(wait_run "$run" 900)"
tasks "$run"
[ "$status" = SUCCEEDED ] || fail "market-data-hourly run $run ended $status, want SUCCEEDED"

step "4/5 Raft: stop the scheduler leader; another takes over"
leader() { api GET /api/v1/cluster/status | json 'd["scheduler"]["leader_id"]'; }
has_leader() { [ -n "$(leader)" ]; }
wait_for 60 "a scheduler leader" has_leader
old="$(leader)"
echo "leader: $old (raft: $(api GET /api/v1/cluster/status | json '"leader node %s, term %s" % (d["raft"]["leader_id"], d["raft"]["term"])'))"
"${compose[@]}" stop "$old" >/dev/null
new_leader() { l="$(leader)"; [ -n "$l" ] && [ "$l" != "$old" ]; }
wait_for 60 "a new scheduler leader" new_leader
echo "new leader: $(leader)"
"${compose[@]}" start "$old" >/dev/null
echo "$old restarted as a standby"

step "5/5 AI: the incident loop"
scripts/demo/demo-failure.sh

step "done: FlowForge ran a workflow over the streaming pipeline, failed over on Raft, and an AI report waits for approval"
cat <<EOF
  dashboard   $web_url   (API key: FF_API_KEY, the Compose dev admin key by default)
  API         $FF_API_URL
  Grafana     http://127.0.0.1:${FF_DEV_GRAFANA_PORT:-3000}
  Jaeger      http://127.0.0.1:${FF_DEV_JAEGER_PORT:-16686}
  Prometheus  http://127.0.0.1:${FF_DEV_PROMETHEUS_PORT:-9090}
Stop it with make dev-down (data kept) or make dev-reset (fresh volumes).
EOF
