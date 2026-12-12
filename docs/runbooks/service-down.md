# Runbook: service down

Alerts: **ServiceDown** (page: every target of a Prometheus job has been unreachable for 1 minute) and **InstanceDown** (ticket: one target of a job for 2 minutes while others still answer). Both come from Prometheus's `up` series, so "down" means Prometheus could not scrape `/metrics`: the process is gone, hung, or unreachable. The AI service has its own alert ([`ai-service-down.md`](ai-service-down.md)). Alert catalogue: [`alerting.md`](../architecture/alerting.md).

## Symptoms

- `up{job="…"} == 0` in Prometheus (`http://127.0.0.1:9090/targets`); the target shows the scrape error.
- **FlowForge / Overview** in Grafana: "Targets down" above 0.

## Impact

| Job | Whole job down | One instance down |
|---|---|---|
| `api` | No REST, SSE or worker gRPC: workers cannot claim or report, the UI is dark | other replicas serve |
| `scheduler` | No scheduling (SchedulerNoLeader fires too) | a follower takes over within the lease TTL |
| `worker` | Queued tasks wait | less capacity; its attempts retry elsewhere ([`worker-unavailable.md`](worker-unavailable.md)) |
| `raft` | Leases frozen ([`raft-quorum-loss.md`](raft-quorum-loss.md)) | none while a majority is up |
| `processor`, `producer` | Market data stops ([`market-data-stale.md`](market-data-stale.md)) | — |
| `postgres`, `timescaledb`, `kafka` | the exporter is down: dashboards lose those panels; check the database itself | — |

Compose runs no processor or producer: those targets are always down there, and Compose's Alertmanager drops ServiceDown for them (`deploy/alertmanager/alertmanager.yml`).

## Diagnosis

```bash
docker compose --profile full --profile observability ps            # Exited, restarting, unhealthy?
docker compose --profile full logs --tail=100 scheduler-2            # the instance the alert names
curl -fsS http://127.0.0.1:8080/readyz                               # the API: 503 names the failing dependency
```

- **Exited:** read the last log lines; a config error fails at startup with the variable's name.
- **Running but not scraped:** the ops listener (`/metrics`) is stuck or the network is partitioned; `/healthz` on the same port tells which.
- **Restarting in a loop:** usually a dependency (Postgres, Raft) it cannot reach at startup.

## Mitigation

1. Restart the instance: `docker compose --profile full up -d <service>`.
2. If it fails again at startup, fix what its log names (config, a dependency) before restarting.
3. Whole-job outages of `api` or `scheduler`: restore one instance first; FlowForge resumes from Postgres state, nothing is lost.

## Verification

`up` is 1 again for the target and the alert resolves (Prometheus evaluates every 15 s).

## Escalation

Escalate to the FlowForge owner when a service keeps crashing after a restart, with its last 200 log lines.
