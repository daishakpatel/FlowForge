# Alerts, runbooks and the log audit

Task 08.03. Metrics and dashboards are in [observability](observability.md), traces in
[tracing](tracing.md). This page covers what pages or files a ticket, why each threshold is what it
is, how the rules are tested, and the audit that keeps every log line structured and free of
secrets.

## Running it

```sh
make trace-up             # the Compose stack with Prometheus, Grafana and Alertmanager (profile observability)
make test-alerts          # promtool check config, the alert unit tests, amtool check of the routing
make alert-failover-check # stop the scheduler leader (no alert), then every scheduler (SchedulerNoLeader pages)
make log-audit            # the whole platform with JSON logs, every line audited (needs uv)
make observability-check  # every observability gate: the two above, make test-metrics, the catalogue/dashboard/rule checks
```

| What | Where (local dev) |
|---|---|
| Alert rules | `deploy/prometheus/alerts.yml`, evaluated every 15 s |
| Alert tests | `deploy/prometheus/tests/*.yml` (promtool), `internal/obs/dashboards/alerts_test.go` |
| Alertmanager | `http://127.0.0.1:9093` (`FF_DEV_ALERTMANAGER_PORT`), `deploy/alertmanager/alertmanager.yml` |
| Notifications | `docker compose logs -f alert-sink`: a webhook receiver that only logs what it gets |
| Prometheus alerts page | `http://127.0.0.1:9090/alerts` |

Alertmanager routes by the `severity` label: `page` to the sink's `/page` (repeated every 30
minutes while firing), `ticket` to `/ticket` (every 4 hours). A real deployment replaces the two
webhook receivers with a pager and a ticket queue. Two inhibit rules page for the cause, not its
consequences: `RaftQuorumLost` silences `RaftNoLeader`, and either Raft alert silences
`SchedulerNoLeader`, since schedulers cannot lead without Raft (master spec §6.2). Compose runs the
continuous producer only in an opt-in profile (see [observability](observability.md)), so its
`ServiceDown` is routed nowhere there; nothing else is dropped.

## Rules for every alert

- **Symptoms, not causes.** Each alert is something a user or an operator feels: no scheduler is
  deciding, events are not reaching Kafka, market data is old, requests wait for database
  connections. CPU, memory and single restarts are dashboard material.
- **Two severities.** `page` means act now: work has stopped or data is going stale. `ticket` means
  act this week, or within the day for a degraded pipeline: something is slower, failing more or
  heading for trouble.
- **A runbook for each.** `runbook_url` points at `docs/runbooks/<name>.md`, which says what it
  means, what to check first and what to do. `TestAlertRules` fails on an alert without one, or
  whose runbook file does not exist.
- **Known metrics only.** `TestAlertRules` checks every expression against
  `metrics/catalogue.yaml` and the recording rules, like the dashboards (08.02).
- **Tested both ways.** Every alert has a promtool case where it fires and one where it must not
  (`TestAlertRules_EveryAlertIsTestedBothWays`). A mutation check during 08.03 changed each
  threshold, window and `for` in turn; the tests caught all 8.

## The catalogue

Durations are the rule's `for`; thresholds are in the expressions in `deploy/prometheus/alerts.yml`.

| Alert | Severity | Fires when | For | Runbook |
|---|---|---|---|---|
| ServiceDown | page | every instance of a service is down (`up` = 0 for the whole job; not `aiops`) | 1m | [service-down](../runbooks/service-down.md) |
| InstanceDown | ticket | one instance is down while others of its service are up | 2m | [service-down](../runbooks/service-down.md) |
| AIServiceDown | ticket | the AI service is down: investigations fail, workflows go on | 2m | [ai-service-down](../runbooks/ai-service-down.md) |
| SchedulerNoLeader | page | schedulers are running and none leads | 30s | [scheduler-failover](../runbooks/scheduler-failover.md) |
| SchedulerLeaderFlapping | ticket | more than 6 scheduler leadership changes in 30 minutes | 1m | [scheduler-failover](../runbooks/scheduler-failover.md) |
| RaftNoLeader | page | Raft nodes are running and none leads | 30s | [raft-quorum-loss](../runbooks/raft-quorum-loss.md) |
| RaftQuorumLost | page | fewer than a majority of Raft nodes are up | 30s | [raft-quorum-loss](../runbooks/raft-quorum-loss.md) |
| RaftCommitLag | ticket | a node's applied index trails the highest commit index by over 1000 entries | 2m | [raft-commit-lag](../runbooks/raft-commit-lag.md) |
| WorkerLeaseExpirySpike | ticket | 3 or more worker leases expired in 10 minutes | none | [worker-unavailable](../runbooks/worker-unavailable.md) |
| TaskFailureRateHigh | ticket | over 25 % of task attempts failed in 15 minutes, with at least 20 attempts | 5m | [task-failures](../runbooks/task-failures.md) |
| ApprovalsPendingTooLong | ticket | an AI proposal has waited over 2 hours for a decision | 5m | [ai-approvals](../runbooks/ai-approvals.md) |
| OutboxBacklogGrowing | ticket | over 100 unpublished events, and more than 10 minutes and 1 hour ago | 10m | [outbox-backlog](../runbooks/outbox-backlog.md) |
| OutboxOldestAgeHigh | page | the oldest unpublished event is over 5 minutes old | 5m | [outbox-backlog](../runbooks/outbox-backlog.md) |
| KafkaConsumerLagGrowing | ticket | the processor is over 10 000 records behind and falling further behind over 15 minutes and 1 hour | 10m | [stream-lag](../runbooks/stream-lag.md) |
| MarketDataStale | page | the newest finalized market-data window is over 2 minutes old, or the processor answers without a freshness series | 2m | [market-data-stale](../runbooks/market-data-stale.md) |
| StreamBackpressureSustained | ticket | the processor has paused consumption for 5 minutes straight | 5m | [stream-lag](../runbooks/stream-lag.md) |
| DLQRateHigh | ticket | over 1 % of market-data events, and over 6 a minute, go to the dead-letter topic | 10m | [stream-dlq](../runbooks/stream-dlq.md) |
| DBLatencyHigh | ticket | a service's Postgres p99 statement latency is over 500 ms | 10m | [database](../runbooks/database.md) |
| DatabaseDown | page | a Postgres or TimescaleDB exporter reports `pg_up` 0 (it answers, its database does not) | 1m | [database](../runbooks/database.md) |
| DBPoolExhausted | page | an instance's requests wait for connections over half the time, with its pool at least 80 % in use | 5m | [database](../runbooks/database.md) |

Metrics added for these (08.03, in the catalogue): `flowforge_db_query_duration_seconds` and the
`flowforge_db_pool_*` gauges and counters (API, scheduler and processor, read from pgxpool's own
statistics at scrape time), and `flowforge_approvals_pending` and
`flowforge_approvals_oldest_pending_age_seconds` (API, refreshed every 15 s). The oldest pending
approval's age is `now() - requested_at`, both on the database's clock, so it does not depend on the
TTL in force today; which requests are still pending is decided by `expires_at`, on the service's.

## Why these thresholds

- **Leadership `for: 30s`.** The 04.08 fault report measured scheduler takeover at 6.3 to 8.0 s
  with Compose's 6 s lease and 10 to 13 s with the `00E` defaults (10 s lease, 3 s renew), and Raft
  elections at 3.25 s at most. 30 s is twice the slowest normal failover plus two 15 s evaluations,
  so a failover never pages and a stuck election pages within about 45 s. The task suggested 15 s;
  that would page on every default-settings failover.
- **ServiceDown 1m, InstanceDown 2m.** A whole service down stops work: page fast. One instance
  down while its peers carry on is capacity, not an outage: a ticket, after a restart has had time.
  InstanceDown is suppressed while the whole service is down, so one outage is one alert.
- **The AI service is a ticket.** Without it investigations fail and runs wait in NEEDS_ATTENTION,
  but every workflow still runs (06.06): degraded, not down.
- **Growth over two windows.** The outbox backlog and Kafka lag alert only when they grew over a
  short and a long window, so a burst that is draining, or a replay, does not alert. The age of the
  oldest unpublished event is the paging signal: events that are not leaving at all.
- **MarketDataStale 120 s for 2m.** Windows are one minute and finalize after the 30 s lateness
  allowance, so a healthy stream is never more than about 90 s behind; 120 s held for 2 minutes is
  a stopped feed, processor or database. The processor drops its freshness series when it cannot
  read TimescaleDB, so a missing series while the processor answers (`up` 1) fires too.
- **DatabaseDown on `pg_up`.** The exporters keep answering (`up` 1) while their database is
  down, so `ServiceDown` never sees it; `pg_up` 0 for a minute is the database itself.
- **Rates with a floor.** The task failure rate needs 20 attempts in the window and the DLQ rate
  6 events a minute, so one bad run or one malformed batch does not alert at low traffic.
- **WorkerLeaseExpirySpike has no `for`.** The increase over 10 minutes already smooths it; one lost
  worker is normal and recovery handles it (04.07), three in ten minutes is a pattern.
- **Approvals 2 hours.** Proposals expire after 24 hours (`approvals.DefaultTTL`); two hours
  unanswered means nobody is watching the inbox, while there is still time to decide.
- **DBPoolExhausted needs both signals.** Waiting for a connection alone can be a burst; a busy pool
  alone is fine. Requests waiting more than half the time while the pool is at least 80 % used is
  queueing.

## The log audit

Every process logs one JSON object per line (00E §11) with `ts`, `level`, `msg` and `service`; a
request line (one with `method`) also has a `request_id` or a `trace_id`; `trace_id` and `span_id`
come together; `err` is a string when present. The contract is
`schemas/logs/log-line.schema.json`; `internal/obs/logaudit` checks a log against it.

`make log-audit` (`TestLogAudit`) runs the whole platform with `FF_LOG_FORMAT=json` and tracing on:
Raft coordination, the market-data pipeline, the AI service in mock mode, a market-data run, a run
that fails and is investigated, and requests carrying seeded fake secrets (a bad bearer key, a
password in a query string and in a refused body, a task error message and an investigation
question). After a graceful stop, so the last spans are flushed, it checks every line of every
process:

- valid against the schema;
- no seeded secret, and none of the run's real keys (admin, worker, AI service), anywhere, in any
  line, JSON or not. The real keys do reach a log line, each process's `starting` config dump, so
  this checks that redaction works rather than that nothing was logged: with config redaction
  disabled, the audit fails on the API's second line;
- every `trace_id`/`span_id` pair is a span the in-test OTLP receiver actually got;
- the AI service's request lines carry the failing run's own trace id.

Outside the e2e suite, `go run ./scripts/ci/check-logs [-secret v]... file|-` audits any log, for
example `docker compose logs --no-color --no-log-prefix flowforge-api | go run ./scripts/ci/check-logs -`.

08.03 fixed what the audit found: Go lines with `"err": null` (a nil error now adds no field), the AI
service's plain-text lines (uvicorn's and libraries' lines now go through its JSON formatter; uvicorn's
access line, which carried the raw path and query, is replaced by the service's own `http request`
line with the route pattern), and AI lines without `trace_id`/`span_id`.

## Limits

- The rules assume the scrape config lists only what is deployed, as Compose's does (the
  schedulers run only with Raft). With `FF_COORDINATION=local`, drop the `raft` job: otherwise
  `ServiceDown` and `RaftQuorumLost` fire, and `RaftQuorumLost` inhibits `SchedulerNoLeader`.
- `KafkaConsumerLagGrowing` reads a series the processor drops when it cannot read Kafka; that
  outage shows as `MarketDataStale` (the feed stops) rather than as lag.
- `flowforge_db_query_duration_seconds` times statements and COPYs until their rows close, so a
  caller slowly reading a large result adds to it.
- Alertmanager and its sink are development containers: no persistence, no authentication, bound
  to `127.0.0.1` like Prometheus and Grafana; don't publish their ports on another address.
- The alert unit tests and the audit run in CI (`metrics-audit` job); the Compose failover check
  (`make alert-failover-check`: stop the scheduler leader, another takes over and nothing fires; stop
  every scheduler, `SchedulerNoLeader` fires in about a minute and pages `alert-sink`) needs the
  stack, so it is run by hand; its result is in the 08.03 report.
- In a reused dev database, proposals left pending by earlier demos fire `ApprovalsPendingTooLong`
  after two hours, correctly, until they are decided or expire.
- Thresholds are first estimates from the 04.08 fault measurements and the components' design
  limits, not from production traffic: revisit them once there is history, with the same promtool
  tests.
- The oldest-approval age assumes every request was made with the approval TTL the API runs with
  (24 h); changing it makes the age wrong until the older requests are decided or expire.
