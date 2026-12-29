# Distributed tracing

Task 08.01 (NFR-OBS-02, ADR-018 and its 08.01 amendment). One workflow run is one trace: from
the request that created it, through every task attempt, the results the workers report, the
events the relay publishes, and the AI investigation, if one runs.

## Propagation map

Every hop carries a W3C `traceparent`. Where a hop is asynchronous, the traceparent is stored
with the data that crosses it.

| Hop | Carrier | Span on the receiving side |
|---|---|---|
| Client → API | `traceparent` HTTP header (optional) | `http.<route pattern>`, service `flowforge-api` |
| API → database | `workflow_runs.trace_context`, set when the run is created | `db.<query name>` for each query inside a trace |
| Database → scheduler | the run row it locks | `scheduler.tick` **links** to the run's trace (it is not a child of it) |
| Scheduler → worker | the lease: `Task.traceparent`, from `trace_context` | `worker.execute` (`run_id`, `task_id`, `attempt_id`, `task_type`) |
| Worker → API (gRPC) | gRPC metadata | `worker.v1.WorkerService/CompleteTask`, `/FailTask`, `/ShipLogs` |
| Worker → AI service | `traceparent` HTTP header | FastAPI's server span, then `ai.investigation`, `ai.node.<name>`, `ai.tool.<name>` (service `aiops`) |
| AI service → API | `traceparent` HTTP header (`/internal/v1`) | `http.<route pattern>` |
| State change → Kafka | the event envelope's `trace`, then the `traceparent` Kafka header | `kafka.publish` (service `flowforge-scheduler`, which runs the relay) |
| Kafka → processor | the tick records' `traceparent` header | `processor.batch`: one per batch, parented on its first traced record, linked to the other traces in it |

```mermaid
flowchart LR
  C[client] -->|traceparent?| A[API http span]
  A -->|trace_context| DB[(workflow_runs)]
  DB -.link.- S[scheduler.tick]
  DB -->|lease traceparent| W[worker.execute]
  W -->|gRPC| G[API CompleteTask]
  W -->|HTTP| AI[aiops ai.investigation]
  AI -->|HTTP| R[API /internal/v1]
  A & G & S -->|envelope trace| K[kafka.publish]
  K -->|record header| P[processor.batch]
```

Events a scheduler pass records for a run carry that run's traceparent, not the pass's, so
their `kafka.publish` spans are in the run's trace. Logs written inside a span carry its
`trace_id` and `span_id`.

## Not traced

- The worker's `PollTask`, `Heartbeat`, `Register` and `Deregister` RPCs: they belong to no run,
  and a long poll would start a trace every few seconds.
- A scheduler pass that found no active runs. A pass that found some is a trace of its own,
  even when nothing changed, so a run that waits a long time (on an approval, a timer) adds a
  `scheduler.tick` trace each pass; sampling bounds this.
- The API's `/healthz`, `/readyz` and `/metrics` (probes and scrapes).
- Queries made outside a trace (the database tracer only adds children to a recording span).
- Calls to a model provider: a trace id is not sent to a third party.
- Runs created before migration `0007` have no `trace_context`, so their attempts start traces
  of their own.

## Sampling

`FF_OTEL_SAMPLER` is the share of **new** traces kept, from 0 to 1. Unset, it is `1` outside
prod and `0.1` in prod. Sampling is parent-based: a caller's sampled trace is always continued,
so a run's spans are all kept or all dropped. `0` keeps none. The AI service reads the SDK's
standard `OTEL_TRACES_SAMPLER` variable instead (default: parent-based, always on), and is
always called from inside a trace.

## Span attribute policy

Spans hold **ids, enums, route patterns and counts**, and nothing else:

- yes: `run_id`, `task_id`, `attempt_id`, `task_type`, `http.route` (the pattern, never the
  raw path), `http.request.method`, `http.response.status_code`, `db.operation.name`,
  `messaging.destination.name`, `ai.node`, `ai.tool.outcome`, `ai.investigation_id`;
- never: task input or results, event payloads, log lines, prompts, evidence, model output,
  API keys or tokens, DSNs, prices.

A failed span records an `exception` event whose message is cut to 200 characters, since error
texts can quote input. The AI service's HTTP spans keep the URL without its query string, which
can hold search text. Request and response headers are never recorded: setting
`OTEL_INSTRUMENTATION_HTTP_CAPTURE_HEADERS_*` on the AI service would export its `Authorization`
header, so leave those unset. The tests check this: `internal/obs/tracing` (route names, not paths),
`services/aiops/tests/test_tracing.py` (AI attributes are a closed set; no key in any value) and
`test/e2e/tracing_test.go` (no API key in any exported attribute).

## When the collector is down

Tracing is optional. Exporters connect lazily, do not retry, and drop a batch they cannot send;
`flowforge_otel_dropped_spans_total` counts its spans. Spans dropped because the in-memory
queue (4,096 spans) was full are not counted, and the SDK's own error messages are discarded
(an unreachable collector would log on every batch), so the counter is the only signal. Workflows are unaffected
(`TestTracing_CollectorOutageIsHarmless`).

## Running it

```sh
make trace-up      # the full Compose stack plus Jaeger (profile observability)
make trace-demo    # one failing run and its AI investigation; prints the Jaeger URL
```

Jaeger's UI is on `http://127.0.0.1:16686` (`FF_DEV_JAEGER_PORT`). Jaeger v2 takes OTLP itself,
so Compose runs no separate OpenTelemetry Collector: the Go services send OTLP/gRPC to
`jaeger:4317`, the AI service OTLP/HTTP to `jaeger:4318`. The AI service exports only when
`FF_DEV_AI_OTLP_ENDPOINT` is set (`make trace-up` sets it): its exporter retries and logs every
batch when no collector runs. Compose runs the market-data
processor in the `streaming` and `full` profiles; `processor.batch` spans appear only where it runs.

## Code

- `internal/obs/tracing`: the provider and exporter (`Start`, `Setup`), the HTTP middleware,
  the pgx query tracer, the gRPC stats handlers and the traceparent helpers.
- `services/aiops/src/aiops/obs/tracing.py`: the AI service's provider and instrumentation.
