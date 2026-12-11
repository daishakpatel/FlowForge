# Using the dashboard

The dashboard (`web/`) is where operators watch runs, read their logs, act on them, and check the cluster and the market-data pipeline. This guide is the tour; how it is built is in [`docs/architecture/web-ui.md`](../architecture/web-ui.md).

## Start it

```sh
make failover-up              # the control plane in Compose (3 schedulers, Raft, API, 2 workers)
make web-dev                  # the dashboard on http://localhost:5173, /api proxied to the API
```

Sign in with an API key. Viewers can read every page; operators and admins also get the run actions. The key stays in this browser tab only (session storage), and closing the tab forgets it.

## Runs and their task graph

Open a run from **Runs**. The page shows:

- **The run's status and actions.** Operators get the actions the run's state allows: **Pause** (running), **Resume** (paused), **Retry failed tasks** (failed or needs attention) and **Cancel run**. Each asks for confirmation; retry also asks for a reason. The result appears as a message in the corner.
- **The task graph.** One box per task, left to right in dependency order. Each box shows its status as an icon and a word (✓ SUCCEEDED, ✕ FAILED, ↻ RETRY_WAIT, …), how many attempts it took, and "run k of k" once a rerun has made new instances. A dashed, labelled arrow means the task runs on a condition (on failure, always, or an expression) rather than only after success. Drag to pan; scroll or use the buttons to zoom.
- **The task table** under the graph lists the same tasks. Use it from the keyboard, or when a run has more than 500 tasks, where only the table is shown.

![The run page: graph, task table and a failed task's panel](img/run-detail.png)

Click a task (in the graph or the table) to open its panel; the address keeps `?task=<name>`, so the view can be shared.

- **Instance:** after a rerun, pick an older instance to see its attempts.
- **Attempts:** one row per attempt, oldest first, with its status, the worker that ran it, its fencing token, how long it ran and its error. A bar shows when each attempt ran relative to the others.
- **Logs:** pick an attempt (the newest by default), filter by minimum level or text, and follow new lines as they arrive. A running attempt's log is read again every 2 s. A line longer than 8 KiB is cut by the API and marked `truncated`. **Download** saves the lines loaded so far.
- **Input and result** as stored. Secrets in log lines and error messages are masked as `***` before they are stored.
- **Rerun this task** (operators, on a failed run): runs the task again, and each descendant that did not succeed, as new instances.

## Workers & Cluster

- **Quorum banner:** whether the Raft KV has a leader, and how many of its nodes answer. Without quorum no scheduler can lead, so no tasks are dispatched.
- **Scheduler leader:** which scheduler leads, its fencing epoch and since when. A warning shows if Postgres's fence is at a different epoch.
- **Raft nodes:** each node's address, whether it is the leader, whether it answers, and how far it lags the leader's commit index.
- **Workers:** each worker's status (ACTIVE, LOST once it misses its lease, DEREGISTERED), running tasks out of its capacity, queues, task types and when it was last seen.

The page refreshes on every worker or scheduler event and at least every 5 s, so a failover shows within seconds. What to do when a scheduler or worker goes: [`scheduler-failover.md`](../runbooks/scheduler-failover.md), [`worker-unavailable.md`](../runbooks/worker-unavailable.md).

![Workers & Cluster](img/cluster.png)

## Market Data

The page needs the API to reach TimescaleDB and the processor (`FF_MD_PG_DSN`, `FF_PROCESSOR_STATS_URL`). Without them each panel says the source is unavailable; the rest of the dashboard works.

- **Pipeline:** consumer lag (total and per partition), inserts per second, backpressure, the database write p95, and the counters: duplicates, dead letters, late events and batch failures.
- **Freshness:** how old the newest tick is, and the ten stalest symbols. Green is under 2.5 min, amber under 5 min, red past 5 min (the quality check's staleness limit) or no ticks at all.
- **Symbol:** pick a symbol, a window size (1m or 5m) and a range (1, 6 or 24 hours) for the candle chart (hollow: closed up; filled: closed down; hover a candle for its numbers; **Table view** lists them) and the data-quality check: completeness and its findings (gaps, staleness, anomalies).

Everything refreshes every 5 s; **Pause refresh** holds the page still while you read it.

## When something looks wrong

- **The header says "Live updates down: refreshing every 5 s":** the event stream is reconnecting. The pages stay correct, just up to 5 s behind.
- **An error box shows a code and a request id:** the API refused or failed the call. Quote the request id when reporting it; the API's logs carry the same id.
- **Run actions are missing:** the key is a viewer key, or the run's state does not allow the action (for example, a succeeded run can't be cancelled).
