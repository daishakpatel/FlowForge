# Benchmark methodology

How FlowForge's performance numbers (task 09.03, master spec §6.1, NFR-PERF-01) are produced, so
that anyone can re-run them and read them correctly. The results and their analysis are in
[performance-report.md](performance-report.md); the raw results are `docs/testing/results/*.json`.

Absolute numbers belong to the machine they ran on. Nothing else in the docs promises them.

## Running

| Command | What it does |
|---|---|
| `make bench` | Every scenario with the settings below, then the report. About 3–4 hours. |
| `make bench-one SCENARIO=L6a` | One scenario (`L1a L1b L2 L3 L4 WL L5a L5b L6a L6b L7 L8`), then the report. |
| `make bench-smoke` | Every scenario for seconds, into `tmp/bench-smoke`: proves they run, measures nothing. CI runs it on every push (`bench-smoke` job). |
| `make bench-report` | Re-renders the report's generated section from `docs/testing/results`. |
| `make profile-engine` / `make profile-stream` | CPU and heap profiles under L1b / L5a load into `tmp/profiles` (`go tool pprof -top tmp/profiles/L1b-scheduler.cpu.pprof`). |

The scenarios need Docker (each starts its own Postgres, TimescaleDB, Kafka) and, for L8, `uv`
(the AI service runs from `services/aiops`). Close other heavy work first: the host's load average
is recorded with every rep, and a rep run on a busy host says so.

## What runs

- **The shipped binaries.** The scenarios are Go tests with the build tags `e2e,load`
  (`test/e2e/load_*_test.go`) on the e2e harness, which builds every `cmd/` binary. With the `load`
  tag they are built **without** the race detector, as they ship.
- **The shipped settings.** The e2e suite shortens timings to keep tests fast; the scenarios put
  the 00E §6 defaults back: scheduler tick 500 ms, worker lease 15 s, heartbeat 5 s, leader lease
  10 s renewed every 3 s (L7), Raft election timeout 1 s and heartbeat 100 ms (the binary's
  defaults), info-level JSON logs. Real workers have 4 slots each, as in `docker-compose.yml`.
- **A fresh deployment per rep.** Every rep starts its own containers and processes, so no rep
  inherits another's tables, caches or consumer offsets.
- **Realistic payloads.** Each run's input is 1 KiB; Raft values are 256 bytes over 1,000 keys;
  ticks are full `market.ticks` envelopes, encoded by the real producer.
- **The environment is captured** by `scripts/bench/capture-env.sh` into `results/env.json`: CPU,
  cores, memory, OS, disk, the host's load average, Docker and its VM's memory, Go, the Postgres,
  TimescaleDB and Kafka images, the commit (with `-dirty` when the tree has changes) and a config
  hash (of the config defaults and the scenario files, which hold every override).

## Timing

| Setting | Default | Variable |
|---|---|---|
| Warm-up, discarded | 60 s | `FF_BENCH_WARMUP` |
| Measured window (steady state) | 5 min | `FF_BENCH_DURATION` |
| Repetitions per scenario (and per variant: L2's 10/50/100 workers) | 3 | `FF_BENCH_REPS` |
| Trials per rep, for failover and recovery (WL, L6b, L7, L8) | 20 | `FF_BENCH_TRIALS` |
| L5b backlog | 1,000,000 events | `FF_BENCH_EVENTS` |

The load is offered for the warm-up plus the window without a break; only what happens inside the
window is counted. Trial-based scenarios have no warm-up: each trial is one complete event (a kill
and the recovery from it), and every trial is recorded.

## Load and latency

**Open loop at a fixed arrival rate.** `test/load.Open` starts request *i* at `start + i/rate`
whether or not earlier requests have finished (up to an in-flight cap), so a slow system receives
the load it is offered rather than a politely reduced one. A closed loop (send, wait, send) hides
slowness: when the server stalls, the client stops asking and the stall never appears in the
numbers. This is *coordinated omission*, and a schedule of arrivals avoids it.

**Latency from the intended start.** A client-side latency is measured from the time the request
was *scheduled* to start, not from when the generator got round to sending it, so time spent
queued behind a stall counts. The generator's own lag behind its schedule (its goroutine waiting
for a CPU, say) therefore counts *against* FlowForge, never for it, and every rep records the
largest lag as `generator_max_lag_ms`. If the generator falls more than 1 s behind (`load.MaxLag`:
the offered pattern itself changed) or achieves less than 95 % of the offered rate, the rep is
marked **not valid** (it measured the generator, not FlowForge) and the reason is written next to it.

A rep during which the host slept is also not valid: on macOS the monotonic clock and Docker's VM
both stop while the Mac sleeps, so such a rep's window holds a gap instead of load. Each rep
compares the wall clock with the monotonic clock (`load.Slept`) and records the sleep in its notes.
Run the suite with the machine kept awake (`caffeinate`, lid open).

**Both ends of an interval come from one clock, or are corrected to one.** Times inside FlowForge are read from the rows
written by the transitions themselves. Postgres runs in Docker's VM, whose clock can drift from the
host's, so each interval says which clock it uses:

| Metric | From | To | Clock |
|---|---|---|---|
| Dispatch latency (L1, L2) | the task's `task.ready` event | its first `task.started` event after it (`workflow_events.created_at`); a task not started when the rep ends counts with its wait so far, and `dispatch_unstarted` counts them | Postgres |
| Outbox lag (L4) | `outbox.created_at` (Postgres) | `outbox.published_at` (set by the scheduler's relay, on the host) | corrected by `clock_offset_ms`, Postgres's clock minus the host's at the midpoint of the fastest of five round trips; `clock_offset_error_ms` (half that round trip) bounds what remains |
| Worker-loss reassignment (WL) | `clock_timestamp()` right after the SIGKILL | the next attempt's `started_at` | Postgres |
| Stream freshness (L5a) | the tick's `event_time` (stamped by the generator when it is sent) | `market_ticks.ingested_at` (stamped by the processor) | the host |

Client-side times (L3 API, L6 Raft, L6b/L7 failover, L8 AI) use the test process's monotonic clock.

**Failed calls.** In most scenarios a failed request makes the rep not valid: it is a bug, not a
measurement. L6a is the exception, because there failing is how overload shows. A Raft call that
cannot be served queues until the client's 10 s deadline, so L6a records every call, failed or not,
with the time it took, counts the failures, and keeps 4,096 calls in flight so that waiting calls
never slow the schedule. A target is then missed by a large p99, not hidden by missing samples.

**Percentiles are exact.** Every sample is kept, and quantiles are nearest-rank: the p-quantile of
*n* samples is the ⌈p·n⌉-th smallest. In SQL that is `percentile_disc`, which computes the same.
The task suggested HDR histograms; with at most a few hundred thousand samples per rep, keeping
them all is cheaper than a histogram and has no bucket error. Reported per metric: `n`, p50, p95,
p99 and max. A p99 over fewer than 100 samples is the maximum in disguise, and the report says so
where it matters.

## Result files

One file per scenario, `docs/testing/results/<scenario>.json`, written by `test/load.Save`:

```json
{
  "scenario": "L1b",
  "title": "Throughput, 8 workers × 4 slots, ...",
  "runs": [
    {
      "rep": 1,
      "at": "2026-12-13T20:05:11Z",
      "commit": "0f1614e-dirty",
      "load_avg": "3.12 2.80 2.41",
      "params": {"workers": 8, "capacity": 4, "runs_per_s": 30, "tasks_per_run": 10, "input_bytes": 1024},
      "metrics": {"tasks_per_s": 87.4, "dispatch_p95_ms": 105.9, "offered_per_s": 30, "achieved_per_s": 30.0},
      "valid": true,
      "notes": ""
    }
  ]
}
```

`metrics` holds only numbers; the units are in the names (`_ms`, `_s`, `_per_s`, `_n` for sample
counts, `_match` for 1/0 checks). A rep that crashes before measuring, or whose test fails after
measuring, is recorded and marked not valid; a skipped rep (no Docker, or no Python for L8) is not
recorded and leaves the committed results alone. `run-all.sh` deletes a scenario's results before
running it and, if the whole scenario dies before saving, writes one not-valid record in their
place, so the report never shows an earlier run as this one. `results/env.json` describes the
machine; `results/<scenario>.log` (ignored by git) is the test output of the last run.

## Comparing

- **Against a target**, a scenario is judged on its **worst valid rep**: the highest value for a
  latency or time limit, the lowest for a rate. A target with no valid rep is **NOT MEASURED**,
  never a pass. Misses lead the report.
- **Between reps** (variance): the report gives the range over the valid reps. Reps agree when
  their spread, (max − min) / median, is within **20 %** for rates and for latencies of 10 ms or
  more, and within **5 ms** below that. A wider spread is reported, with its likely cause (usually
  host load, which each rep records), rather than averaged away.
- **Between commits or machines**: only results with the same `config_hash` and the same machine
  description compare directly. Otherwise compare the shape (where time goes, what saturates), not
  the absolute numbers.
- **No tuning to hide a result.** Any setting changed from the shipped defaults for a run is listed
  in the report's *Tuning* section; there was none for the committed results unless it says so.

## Scenarios

| | What it offers | What it measures | §6.1 target |
|---|---|---|---|
| **L1a** | the 10-task DAG at 1 run/s, 4 idle workers | READY→RUNNING latency | p95 < 250 ms |
| **L1b** | the 10-task DAG at 30 runs/s (300 tasks/s), 8 workers | tasks/s and runs/s completed in the window, dispatch latency, create-run latency, work left at the end | ≥ 200 tasks/s |
| **L2** | the 10-task DAG at 10 runs/s, 10/50/100 single-slot workers (in-process, FlowForge's real worker runtime and gRPC client, noop handler) | dispatch latency and tasks/s as the polling and heartbeat load grows | — |
| **L3** | create-run at 50/s and get-run at 200/s together | API latency, client side | — |
| **L4** | the 10-task DAG at 10 runs/s, relay publishing to a real broker | outbox→Kafka lag | — |
| **WL** | a task running on a worker that is SIGKILLed (20 trials) | kill → the next attempt starts on another worker | ≤ lease TTL + 2 ticks (16 s) |
| **L5a** | 5,000 ticks/s, live, 20 symbols over 6 partitions, one processor; with the shipped worker counts (2 decode, 4 persist: the variant the target is judged on) and with 6 of each, one per partition | rows stored per second, freshness, and the best and worst partition's freshness p95 | ≥ 5,000 events/s (≥ 4,750 stored, the generator's ±5 %) |
| **L5b** | 1,000,000 ticks published while the processor is stopped, then drained; then replayed by a new consumer group | drain rate (the processor's capacity), replay time, the stored aggregates' digest against the generated ticks', clean and after replay | ≥ 5,000 events/s; replay identical |
| **L6a** | Raft puts and linearizable gets at 200/s each (the target) and at 25/s each, then 64 closed-loop writers for 30 s | write and read latency (a failed call counts with its time to fail), write throughput | write p99 < 50 ms at 200/s (the 200/s variant) |
| **L6b** | SIGKILL of the Raft leader (20 trials) | kill → the first committed write | ≤ 3 s |
| **L7** | SIGKILL of the leading scheduler of three (20 trials) | kill → a new leader holds the lease and has fenced its epoch | ≤ 10 s |
| **L8** | AI investigations of a failed run, one at a time, mock model (20 trials) | POST → a finished status (polled every 50 ms) | < 5 s |

L5 has two parts because §6.1's "≥ 5,000 events/s" can mean the processor's capacity (L5b's
drain: it runs flat out on a backlog) or keeping up with a live 5,000/s (L5a: offered exactly that,
so it can only show it keeps up, at ≥ 95 % of the offered rate, not how far beyond).

## Profiling

Every service serves `net/http/pprof` under `/debug/pprof/` on its HTTP listener when
`FF_PPROF_ENABLED=true`. It is off by default, and the config loader refuses `true` when
`FF_ENV=prod`, because the endpoints are unauthenticated. With `FF_BENCH_PROFILE=<dir>`, the
scenarios turn it on and take a 20 s CPU profile at the start of the measured window and a heap
profile after it: L1b profiles the API, the scheduler and one worker; L5a the processor. A CPU
profile must be shorter than the metrics server's 30 s write timeout, or pprof refuses it.
