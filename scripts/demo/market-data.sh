#!/usr/bin/env bash
# market-data.sh — the market-data workflow end to end (task 05.10): a run that succeeds, then a
# stalled processor and the failure branch the run takes. docs/architecture/marketdata-workflow.md.
#
# Needs a running API and scheduler and FF_API_KEY (an operator or admin key), as engine-demo.sh
# does (docs/testing/e2e.md, "Running the demo"). The script starts the rest on this host — the
# streaming profile (TimescaleDB, Kafka), the marketdata schema and topics, flowforge-processor and
# a worker with the market-data handlers — and stops the two processes when it ends.
#   FF_API_URL          the API (default http://localhost:8080)
#   FF_API_GRPC_TARGET  the API's gRPC address, for the worker (default localhost:9090)
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
cd "$root"
: "${FF_API_KEY:?set FF_API_KEY to an operator or admin API key}"
export FF_KAFKA_BROKERS="${FF_KAFKA_BROKERS:-localhost:${FF_DEV_KAFKA_PORT:-19092}}"
export FF_MD_PG_DSN="${FF_MD_PG_DSN:-postgres://md:md@localhost:5433/marketdata?sslmode=disable}"
group="demo-processor-$$"
proc_addr="127.0.0.1:18085"
ctl=bin/flowforgectl

step() { printf '\n== %s\n' "$*"; }
pids=()
cleanup() {
  for pid in "${pids[@]}"; do
    kill -CONT "$pid" 2>/dev/null || true # a stopped process handles SIGTERM only once continued
    kill "$pid" 2>/dev/null || true
  done
  wait 2>/dev/null || true
}
trap cleanup EXIT

step "streaming profile, marketdata schema and topics"
make dev-up PROFILE=streaming
make migrate-up DB=marketdata
make topics
mkdir -p bin
for b in flowforge-processor flowforge-worker flowforgectl; do go build -o "bin/$b" "./cmd/$b"; done

step "flowforge-processor (group $group) and a worker with the market-data handlers"
FF_STREAM_GROUP="$group" FF_PROCESSOR_HTTP_ADDR="$proc_addr" FF_STREAM_PROVISIONAL_INTERVAL=1s \
  bin/flowforge-processor >bin/demo-processor.log 2>&1 &
processor=$!
pids+=("$processor")
until curl -fsS "http://$proc_addr/readyz" >/dev/null 2>&1; do sleep 1; done
token="$("$ctl" -o json api-keys create --name "demo-md-worker-$$" --role worker | sed -n 's/^  "key": "\(.*\)".*/\1/p')"
FF_WORKER_TOKEN="$token" FF_WORKER_ID="demo-md-worker" FF_WORKER_QUEUES=default FF_WORKER_CAPACITY=4 \
  FF_API_GRPC_TARGET="${FF_API_GRPC_TARGET:-localhost:9090}" FF_WORKER_HTTP_ADDR=127.0.0.1:18082 \
  FF_STREAM_GROUP="$group" FF_PROCESSOR_READY_URL="http://$proc_addr/readyz" \
  bin/flowforge-worker >bin/demo-worker.log 2>&1 &
pids+=("$!")

step "register the workflows (YAML, converted by flowforgectl)"
"$ctl" workflows create -f workflows/market-data-demo.yaml
"$ctl" workflows create -f workflows/market-data-hourly.yaml
echo "market-data-hourly's cron trigger: $ctl triggers create --name market-data-hourly --workflow market-data-hourly --schedule '0 * * * *'"

start_run() { "$ctl" -o json runs start market-data-demo | sed -n 's/^  "id": "\(run_[^"]*\)".*/\1/p' | head -1; }
finish() {
  "$ctl" runs watch "$1" || true # exits non-zero when the run fails: that is the point of the second run
  "$ctl" runs tasks "$1"
}

step "a healthy run: generate the batch, catch up, check quality, publish the summary (its result holds the digest)"
run="$(start_run)"
echo "run $run"
finish "$run"

step "a stalled run: the processor freezes once ensure_processor has passed (a hung consumer the health check missed)"
run="$(start_run)"
echo "run $run"
until "$ctl" runs tasks "$run" | grep -Eq 'ensure_processor[[:space:]]+SUCCEEDED'; do sleep 0.2; done
kill -STOP "$processor"
echo "processor stopped; wait_for_catchup should fail after its retries, then ai_investigation (a placeholder) and notify run"
finish "$run"

step "resume the processor: its backlog drains"
kill -CONT "$processor"
echo "logs: bin/demo-processor.log, bin/demo-worker.log"
