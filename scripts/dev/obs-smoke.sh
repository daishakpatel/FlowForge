#!/usr/bin/env bash
# obs-smoke.sh: the metrics stack's scenario check (task 08.02; make obs-smoke).
#
# Needs the Compose stack with the observability profile (make trace-up). It runs a workload (the
# trace demo: a failing run and its AI investigation), then checks, retrying while Prometheus
# scrapes and evaluates its rules: Grafana provisioned the nine dashboards and its datasource is
# healthy, Prometheus accepts every dashboard query, and the key series are above zero.
#   GRAFANA_URL     default http://127.0.0.1:3000
#   PROMETHEUS_URL  default http://127.0.0.1:9090
set -euo pipefail
cd "$(dirname "$0")/../.."

grafana="${GRAFANA_URL:-http://127.0.0.1:${FF_DEV_GRAFANA_PORT:-3000}}"
prometheus="${PROMETHEUS_URL:-http://127.0.0.1:${FF_DEV_PROMETHEUS_PORT:-9090}}"

curl -fsS "$prometheus/-/ready" >/dev/null || { echo "Prometheus at $prometheus is not ready; run make trace-up" >&2; exit 1; }
scripts/dev/trace-demo.sh

for attempt in $(seq 1 12); do # rate()s and recording rules need two scrapes (15 s) and an evaluation (30 s)
  if go run ./scripts/ci/check-dashboards.go -grafana "$grafana" -prometheus "$prometheus"; then
    echo "dashboards: $grafana/dashboards/f/ (folder FlowForge)"
    exit 0
  fi
  echo "attempt $attempt failed; retrying in 15 s" >&2
  sleep 15
done
exit 1
