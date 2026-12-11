# Market-data workflow

The flagship workload (task 05.10, FR-KAFKA-15): `market-data-hourly` runs through FlowForge as a workflow of small controller tasks around the long-running stream processor. The workflow **controls and verifies** the pipeline; it never hosts the stream loop (ADR-012). Each task returns within its timeout and is safe to run again (ADR-007).

Code: `internal/worker/handlers/marketdata` (the handlers), `workflows/` (the definitions), `internal/stream/digest` (the aggregate digest), `cmd/flowforge-worker/wire_marketdata.go` (wiring). Tests: `test/e2e/marketdata_workflow_test.go` and the streaming fault suite (`test/fault/streaming`, [fault injection](../testing/fault-injection.md#the-streaming-suite)).

```mermaid
flowchart LR
  E[ensure_processor] --> G[generate_ticks] --> W[wait_for_catchup] --> Q[quality_check]
  Q -->|on_success| S[publish_summary]
  W -->|failed| AI[ai_investigation]
  Q -->|failed| AI
  AI -->|ran| N[notify]
  G -. market.ticks .-> P[(flowforge-processor)]
  P -. market_aggregates .-> Q
```

## The tasks

| Task (type) | Does | Bounded by | Retry-safe because |
|---|---|---|---|
| `ensure_processor` (`ENSURE_PROCESSOR`) | Waits until the processor's `/readyz` (`FF_PROCESSOR_READY_URL`) answers 200 | `wait_seconds` (30) | It only reads |
| `generate_ticks` (`GENERATE_TICKS`) | Publishes a seeded synthetic batch (`seed`, `symbols`, `rate`, `count`) to `market.ticks` | `count` ≤ 200,000; the task timeout | Idempotent by `batch_id` (default: the run id), below |
| `wait_for_catchup` (`WAIT_FOR_CATCHUP`) | Waits until the live group's lag is ≤ `max_lag` **and** the aggregator's dirty set is empty | `timeout_seconds` (60); fails `NOT_CAUGHT_UP`, retryable | It only reads |
| `quality_check` (`QUALITY_CHECK`) | `quality.Load` + `quality.Check` (05.09) over the batch's windows; freshness judged at the batch's end | the task timeout | It only reads; a failed check is `QUALITY_FAILED`, not retried |
| `publish_summary` (`PUBLISH_SUMMARY`) | Reads the batch's stored windows and compares their digest with the expected one; the summary is its result | the task timeout | It only reads |
| `ai_investigation` (`AI_INVESTIGATION`) | Asks the AI service why the run failed and returns its report; the API stores it and turns each proposal into an approval request ([ai-approvals.md](ai-approvals.md), 06.06). Registered only on a worker with `FF_AI_TOKEN` | the task timeout (polls until then); `AI_UNAVAILABLE` and `AI_TIMEOUT` retried | The investigation id is derived from run, task and question, and the AI service returns the existing investigation for it |
| `notify` (`NOTIFY`) | Writes the failure summary as its result (and a warning log) | the task timeout | It only writes its own result |

`REPLAY_RANGE` is registered too, for workflows and approved actions (06.06): it runs a `replay.Service` job per attempt, `rpl-<task id>-<attempt>`, because a job cut short by the attempt's deadline stays cancelled; replaying a range again is safe (ticks are deduplicated, windows recomputed).

A summary "event" is the task's result: the outbox publishes `task.succeeded` for it on `flowforge.task-events` (05.08), and the result is readable at `GET /api/v1/runs/{id}/tasks`.

## Idempotency of `generate_ticks`

- **The marker:** the first attempt stores its resolved spec (with the batch's start) in `market_tick_batches` (migration `0007`). Every later attempt reads it back, so it generates the same ticks with the same event ids, even hours later.
- **Once per batch:** a batch already `published` is returned (`already_published: true`) without publishing again.
- **After a crash:** an attempt that failed midway leaves the batch `publishing`; the next one sends it whole, and the processor stores the repeated ticks once (dedupe by event id).
- **A reused `batch_id` with a different spec** is `BATCH_CONFLICT`, not retried.
- **Limit:** two attempts running at the same moment (a stale attempt and its retry) can both publish; the duplicates are deduplicated the same way, so the stored data is unaffected.
- **Placement:** without a `start`, a batch ends at least a minute before now, on a 5-minute boundary (ticks from the future are rejected). A given `start` must be on a 5-minute boundary, end in the past and be less than 14 days old (older ticks are rejected). A batch of at most 5 minutes of event time has its first window end within 10 minutes of now, inside the processor's default max lateness even with live traffic on `market.ticks`; a longer batch on a busy topic may lose its first windows as `too_late`.
- **Size:** a batch may span at most `digest.MaxRows` windows (symbols × its 1m and 5m windows), so its digest is never read partially.

## The golden digest

`digest.Sum` fingerprints the 1m and 5m windows (OHLCV, VWAP, tick count) with SHA-256, placing each window relative to the batch's start, so a seeded batch has the same digest whenever it is generated. `digest.FromTicks` computes what the pipeline should produce; `digest.Read` reads what it stored.

- **Pinned:** `testdata/golden/market-data-hourly.sha256` is the digest of the workflow's batch (`marketdata.CanonicalSpec`: seed 42, ACME/BETA/GAMMA, 6000 ticks at 20/s). `TestCanonicalBatch_MatchesTheGoldenDigest` checks it without Docker; regenerate with `go test ./internal/worker/handlers/marketdata/ -run Golden -update` and review the diff.
- **Checked:** the e2e run's `publish_summary` result, and every streaming fault scenario, must reach the same digest.
- **Left out:** the indicators (moving average, volatility, anomaly) and the bookkeeping columns.

## Success and failure

- **Success:** every task on the main path succeeds; `ai_investigation` and `notify` are `SKIPPED`; the run is `SUCCEEDED`.
- **A stall or bad data:** `wait_for_catchup` (after its retries) or `quality_check` fails; `ai_investigation` runs (`run_if: on_failure` over both); `notify` runs whenever the investigation was attempted (`run_if_expr: tasks.ai_investigation.status != "SKIPPED"`).
- **Run result:** an AI investigation diagnoses without remediating, so it does not handle the failure: when it succeeds the run ends `NEEDS_ATTENTION` and waits for an operator to decide on its proposals (00E §3.4, 06.06); when it fails too, the run is `FAILED`. An approved `retry_task` reruns the failed task, and the run can then succeed.

## Running it

- **Definitions:** `flowforgectl workflows create -f workflows/market-data-hourly.yaml` (`flowforgectl` converts YAML to the JSON the API takes). `workflows/market-data-demo.yaml` is the same DAG with short waits, for manual runs.
- **Hourly:** `flowforgectl triggers create --name market-data-hourly --workflow market-data-hourly --schedule '0 * * * *'`.
- **Workers** need `FF_MD_PG_DSN`, the `FF_KAFKA_*` settings, `FF_STREAM_GROUP` (the live group) and `FF_PROCESSOR_READY_URL` ([configuration](../configuration.md)). Without `FF_MD_PG_DSN` a worker does not register them, so it is never offered a market-data task; with it, a dependency it lacks fails the task with `HANDLER_NOT_CONFIGURED`.
- **Demo:** [`scripts/demo/market-data.sh`](../../scripts/demo/market-data.sh) starts the streaming profile, the processor and a worker, runs the demo workflow, then freezes the processor right after `ensure_processor` passes to show the failure branch. That freeze races the ingest of a small batch; `TestMarketDataWorkflow_StallTakesTheFailureBranch` makes the stall deterministic (a processor frozen behind a health check that still passes).

## Limitations

- **No real health of the stream loop:** `ensure_processor` trusts `/readyz`; a hung consumer whose health check passes is caught by `wait_for_catchup`, not by it.
- **One processor URL:** `FF_PROCESSOR_READY_URL` names one processor.
- **The batch marker grows** one row per batch; nothing prunes it yet.
- **The demo script** has not been run in CI; its steps are the e2e test's.
