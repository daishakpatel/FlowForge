#!/usr/bin/env bash
# alert-failover-check.sh: the leadership alert's chaos check (task 08.03; make alert-failover-check).
#
# Needs the Compose stack with the observability profile (make trace-up). It stops the scheduler
# leader: another takes over and SchedulerNoLeader must not fire. Then it stops every scheduler:
# SchedulerNoLeader must fire and Alertmanager must page alert-sink. The schedulers are started
# again either way.
#   PROMETHEUS_URL  default http://127.0.0.1:9090
set -euo pipefail
cd "$(dirname "$0")/../.."

prometheus="${PROMETHEUS_URL:-http://127.0.0.1:${FF_DEV_PROMETHEUS_PORT:-9090}}"
schedulers=(scheduler-1 scheduler-2 scheduler-3)
trap 'docker compose start "${schedulers[@]}" >/dev/null 2>&1 || true' EXIT

# value QUERY: the first sample of an instant query ("" when none).
value() {
  curl -fsS --get "$prometheus/api/v1/query" --data-urlencode "query=$1" |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["value"][1] if r else "")'
}
firing() { [ -n "$(value 'ALERTS{alertname="SchedulerNoLeader",alertstate="firing"}')" ]; }
leader() { # the leader's Compose service, from its scrape instance ("scheduler-2:8081")
  curl -fsS --get "$prometheus/api/v1/query" --data-urlencode 'query=flowforge_scheduler_is_leader == 1' |
    python3 -c 'import json,sys; r=json.load(sys.stdin)["data"]["result"]; print(r[0]["metric"]["instance"].split(":")[0] if len(r)==1 else "")'
}

curl -fsS "$prometheus/-/ready" >/dev/null || { echo "Prometheus at $prometheus is not ready; run make trace-up" >&2; exit 1; }
for _ in $(seq 1 36); do # the three schedulers scraped, one leading, no leftover alert
  [ "$(value 'count(up{job="scheduler"} == 1)')" = 3 ] && [ -n "$(leader)" ] &&
    [ -z "$(value 'ALERTS{alertname="SchedulerNoLeader"}')" ] && break # an earlier run's alert has resolved
  sleep 5
done
old="$(leader)"
[ -n "$old" ] || { echo "no single scheduler leader in Prometheus" >&2; exit 1; }

echo "1. stopping the leader $old: another scheduler must take over, SchedulerNoLeader must not fire"
docker compose stop "$old" >/dev/null
start=$(date +%s)
new=""
while [ $(($(date +%s) - start)) -lt 90 ]; do # 30 s for: + two 15 s evaluations, then margin
  if firing; then echo "FAIL: SchedulerNoLeader fired during a normal failover" >&2; exit 1; fi
  cur="$(leader)"
  [ -n "$cur" ] && [ "$cur" != "$old" ] && new="$cur"
  sleep 5
done
[ -n "$new" ] || { echo "FAIL: no new leader within 90 s" >&2; exit 1; }
echo "   $new took over; no alert in 90 s"
docker compose start "$old" >/dev/null

echo "2. stopping every scheduler: SchedulerNoLeader must fire and page alert-sink"
since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
docker compose stop "${schedulers[@]}" >/dev/null
start=$(date +%s)
until firing; do
  if [ $(($(date +%s) - start)) -gt 120 ]; then echo "FAIL: SchedulerNoLeader did not fire within 120 s" >&2; exit 1; fi
  sleep 5
done
echo "   firing after $(($(date +%s) - start)) s"
for _ in $(seq 1 12); do # group_wait 10 s
  if docker compose logs --no-color --since "$since" alert-sink 2>/dev/null | grep -q 'SchedulerNoLeader' &&
    docker compose logs --no-color --since "$since" alert-sink 2>/dev/null | grep -q 'POST /page'; then
    echo "   alert-sink received the page"
    docker compose start "${schedulers[@]}" >/dev/null
    echo "ok"
    exit 0
  fi
  sleep 5
done
echo "FAIL: alert-sink got no page for SchedulerNoLeader" >&2
exit 1
