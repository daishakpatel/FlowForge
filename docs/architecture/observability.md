# Metrics, dashboards and the metrics audit

Task 08.02. Traces are in [tracing](tracing.md), alerts, runbooks and the log audit in
[alerting](alerting.md) (08.03); this page covers metrics.

## Running it

```sh
make trace-up     # the full Compose stack with Jaeger, Prometheus and Grafana
make obs-smoke    # a workload, then: 9 dashboards loaded, datasource healthy, every query valid, key series > 0
```

| What | Where (local dev) |
|---|---|
| Grafana, folder **FlowForge** | `http://127.0.0.1:3000` (`FF_DEV_GRAFANA_PORT`); anonymous users can view, admin password `FF_DEV_GRAFANA_PASSWORD` (default `admin`) |
| Prometheus | `http://127.0.0.1:9090` (`FF_DEV_PROMETHEUS_PORT`), 7 days kept |
| Jaeger | `http://127.0.0.1:16686` |

Prometheus (`deploy/prometheus/prometheus.yml`) has one job per service, and the job name is the
service name the catalogue uses: `api`, `scheduler`, `worker`, `raft`, `processor`, `producer`,
`aiops`, plus the exporters `kafka`, `postgres` and `timescaledb`. Compose runs no market-data
processor or producer, so those two jobs read `up = 0` there; run the binaries in the Compose
network to fill the market-data and Kafka dashboards.

## The catalogue

`metrics/catalogue.yaml` lists every `flowforge_*` metric: its type, labels, owning services and,
for a labelled vector a short run may never touch, `seen_when`. It also sets the labels that may
never appear (ids, users, keys, free text), a cap on each label's distinct values per scrape (64;
`symbol` 51: 50 symbols plus `all`) and the exporter metrics dashboards may use. `00E` §11 is its
prose form.

Three checks use it, all through `internal/obs/catalogue`:

| Check | Runs | Fails on |
|---|---|---|
| `make test-metrics` (`TestMetricsCatalogue`, CI job `metrics-audit`) | the whole platform on Raft, Kafka, the processor, the real AI service in mock mode; a market-data run and a failing run that the AI investigates; then every process is scraped | an undeclared `flowforge_*` metric, a metric on the wrong service, a wrong type or label set, a forbidden label, a label over its cap, a catalogue metric missing from a service |
| `make metrics-check TARGETS="api=http://…/metrics …"` | any running services | the same |
| `make test` (`internal/obs/dashboards` tests) | the committed dashboards and recording rules | a dashboard that differs from the generator; a query, annotation, variable or rule naming an unknown metric, rule or exporter metric |

**Adding a metric:** register it in the owning package (the `obs.Registry` refuses bad names and
labels), add it to `metrics/catalogue.yaml` and `00E` §11, and run `make test-metrics`.

## Dashboards

`internal/obs/dashboards` generates them; `make dashboards` writes `deploy/grafana/dashboards`, which
Grafana loads read-only (`deploy/grafana/provisioning`). Change the Go code, not the JSON: the tests
fail when the two differ. Every dashboard has `job` and `instance` variables, links to the others
(tag `flowforge`) and annotations for scheduler and Raft leader changes.

| Dashboard | Shows |
|---|---|
| Platform overview | targets up and down, workers, the scheduler epoch, API traffic, runs finished, AI investigations, memory |
| Workflow runs and tasks | runs started and finished, task transitions, retries, worker outcomes, run duration p50/p95/p99, task duration p95 by type |
| Scheduler and leadership | leader, epoch, leader changes, tick time, queue depth, loop errors, cron, retention |
| Workers and leases | registered workers, active tasks, workers lost, heartbeat failures, stale rejections, worker API calls |
| Raft | leader, term, commit and applied index, pending proposals, unreachable peers, latency, requests |
| Kafka lag and producer | brokers, consumer-group lag, topic throughput, processor lag, producer results and latency |
| Market-data pipeline | ticks, duplicates, freshness of the 10 stalest symbols (`symbol` variable), late and dead-lettered events, aggregation, backpressure, commits, write time |
| Outbox and databases | outbox backlog, oldest event, publish lag and failures, dead letters, Postgres and TimescaleDB health and size |
| AI copilot | investigations, duration, approvals by status, tool calls, provider calls, tokens, retrieval, AI HTTP traffic |

Recording rules (`deploy/prometheus/recording.yml`) precompute the heavier queries; CI checks the
config and rules with `promtool`.

## Limits

- `flowforge_workers_registered` is set by the leader's recovery loop; followers export 0, so
  dashboards take the `max`.
- Prometheus and Grafana are development containers: no authentication beyond Grafana's dev admin,
  no remote storage; alert rules and Alertmanager are in [alerting](alerting.md). Prometheus is unauthenticated and Grafana lets
  anonymous users view, which is safe only because Compose binds both to `127.0.0.1`; don't publish
  their ports on another address.
- No metric gives a task's failure reason: the workflows board shows worker outcomes and runs by
  status. Each service's own pool and query latency are on the databases board since 08.03
  (`flowforge_db_*`); server-side connections come from `postgres-exporter`.
