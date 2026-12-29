# Runbook: AI service down

Alert: **AIServiceDown** (ticket: every `aiops` target unreachable for 2 minutes). The AI copilot is advisory: FlowForge runs workflows without it. Alert catalogue: [`alerting.md`](../architecture/alerting.md); the service: [`ai-service.md`](../architecture/ai-service.md).

## Symptoms

- `up{job="aiops"} == 0`; **FlowForge / AI copilot** shows no investigations.
- `AI_INVESTIGATION` attempts fail with `AI_UNAVAILABLE` (retried per the task's retry policy, then the task fails with `AI_INVESTIGATION_FAILED`).
- The dashboard's "Investigate" button answers 503.

## Impact

Failed runs get no AI report or proposals until it is back; nothing else is affected. Runs whose investigation used up its retries end `FAILED` rather than `NEEDS_ATTENTION`.

## Diagnosis

```bash
docker compose --profile full ps ai-ops
docker compose --profile full logs --tail=100 ai-ops      # JSON lines; startup errors name the setting
curl -fsS http://127.0.0.1:8000/readyz                    # 503 names the failing dependency (database, provider)
```

- **Exited at startup:** a settings error (`AI_*`), or `AI_DB_URL` unreachable.
- **Live mode:** the LLM provider's outage shows as `flowforge_ai_provider_calls_total{outcome!="ok"}` rather than as this alert.

## Mitigation

1. `docker compose --profile full up -d ai-ops`.
2. After it is back, rerun the failed runs that should be investigated (`POST /api/v1/runs/{id}/rerun` reruns the AI task below the failed one), or use "Investigate" on the run page.

## Verification

`up{job="aiops"}` is 1, `/readyz` is 200, and a new investigation completes.

## Escalation

Provider outages (live mode): switch `AI_MODE=mock` for the demo and escalate to whoever owns the provider account.

## Related alerts

- **AIServiceDown** (ticket, after 2m): The AI service has been down for 2 minutes: AI investigations fail and are retried

The rules are in `deploy/prometheus/alerts.yml`; how they route and how they are tested: [`alerting.md`](../architecture/alerting.md).
