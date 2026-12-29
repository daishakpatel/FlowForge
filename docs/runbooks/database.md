# Runbook: database latency and pool exhaustion

Alerts: **DatabaseDown** (page: an exporter reports `pg_up` 0 for 1 minute: Postgres or TimescaleDB itself is not answering; start there), **DBLatencyHigh** (ticket: a service's p99 Postgres statement time is over 500 ms for 10 minutes) and **DBPoolExhausted** (page: a service instance's callers wait over 0.5 s per second for connections while over 80% of its pool is in use, for 5 minutes). The last two come from the services' own metrics (`flowforge_db_query_duration_seconds`, `flowforge_db_pool_*`): the API and scheduler use `flowforge`, the processor uses TimescaleDB. Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- **FlowForge / Outbox and databases:** "Query p95 by service" up; "Pool connections in use and limit" at the limit; "Time spent waiting for a connection" non-zero.
- API latency and scheduler tick duration rise; requests may time out.

## Impact

Everything that service does slows down. A starved scheduler pool delays scheduling; a starved API pool delays requests and workers' reports.

## Diagnosis

```bash
docker compose exec postgres psql -U flowforge -c \
  "SELECT state, wait_event_type, count(*) FROM pg_stat_activity GROUP BY 1, 2 ORDER BY 3 DESC;"
docker compose exec postgres psql -U flowforge -c \
  "SELECT pid, now() - query_start AS age, left(query, 80) FROM pg_stat_activity WHERE state <> 'idle' ORDER BY age DESC LIMIT 10;"
docker stats --no-stream flowforge-postgres-1 flowforge-timescaledb-1   # container names, not service names
```

- **Long-running or blocked statements:** a lock or a slow query; the oldest ones are at the top.
- **Many `idle in transaction`:** a stuck caller holds connections (the scheduler bounds this with `idle_in_transaction_session_timeout`).
- **CPU or disk saturated:** the database host is the bottleneck.

## Mitigation

1. Cancel a runaway statement: `SELECT pg_cancel_backend(<pid>);`.
2. Give the database host more CPU or faster disk.
3. Raise the pool size (`pool_max_conns` in the DSN) only when Postgres has headroom; otherwise more connections make it worse.

## Verification

p99 latency and connection waits drop; the alerts resolve.

## Escalation

Escalate to whoever runs the database with the `pg_stat_activity` output above.

## Related alerts

- **DatabaseDown** (page, after 1m): {{ $labels.job }} has not answered its exporter for 1 minute
- **DBLatencyHigh** (ticket, after 10m): {{ $labels.job }} Postgres p99 statement latency is over 500 ms
- **DBPoolExhausted** (page, after 5m): {{ $labels.job }} {{ $labels.instance }} is waiting for database connections: its pool is over 80% in use

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
