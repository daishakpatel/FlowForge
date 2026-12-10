# Knowledge base corpus

What the AI operations copilot retrieves from (task 06.03; design in [`docs/architecture/ai-kb.md`](../docs/architecture/ai-kb.md)).

- `runbooks/`: short incident notes written for retrieval, one per incident type, each tagged `incident`.
- [`sources.yaml`](sources.yaml): repository documents linked rather than copied: `docs/runbooks/`, `docs/architecture/` and sections of the contracts reference (error catalog, state machines, schemas, Kafka contract, metric names).

Every `*.md` here except this README needs front matter:

```yaml
---
doc_id: incident-kafka-lag        # unique; ^[a-z0-9][a-z0-9._-]{0,127}$
title: "Incident: Kafka consumer lag is growing"
type: runbook                     # runbook | architecture | reference
tags: [incident, kafka, lag]      # ^[a-z0-9][a-z0-9-]{0,39}$, at most 20
version: 1
---
```

Ingest it with `make ai-kb-ingest` (or `python -m aiops.kb.ingest --path kb/`): unchanged chunks are skipped, and documents no longer here are deleted. Retrieval quality is checked by `services/aiops/eval/retrieval_seed.jsonl`: add a query there when you add a note.
