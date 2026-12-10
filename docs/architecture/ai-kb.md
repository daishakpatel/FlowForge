# AI knowledge base

The AI operations copilot cites FlowForge's runbooks and documentation. Task 06.03 builds the knowledge base it retrieves from: a corpus in the repository, an idempotent ingestion into pgvector, and a LangChain retriever that returns cited chunks. Code: `services/aiops/src/aiops/kb/`. Contract: `00E` §10 (routes) and §13 (tables).

```mermaid
flowchart LR
  kb[kb/*.md + sources.yaml] --> load[load_corpus]
  load --> chunk[chunk_document<br/>headings, then 800/100]
  chunk --> diff{content_hash<br/>changed?}
  diff -- yes --> embed[EmbeddingProvider] --> upsert[(kb_chunks<br/>embedding, tsv)]
  diff -- no --> skip[skip]
  q[query] --> r[PgVectorRetriever]
  upsert --> r
  r -->|cosine + full-text, RRF| docs[Documents with citations]
```

## Corpus

`kb/` is checked in and versioned:

- **`kb/runbooks/`:** 12 short incident notes written for retrieval: worker unavailable, scheduler failover, Raft quorum loss, Kafka lag, stale market data, DLQ spike, DB latency, outbox backlog, replay procedure, task retry policy, timeout tuning and lease expiry spike. Each is tagged `incident` and has Symptoms, Likely causes, Diagnosis, Mitigation and Related sections.
- **`kb/sources.yaml`:** links rather than copies, so the knowledge base cannot drift from the documents it quotes. It covers `docs/runbooks/*.md` (`runbook-<name>`), `docs/architecture/*.md` (`arch-<name>`), and six sections of `00E`: the error catalog, state machines, the FlowForge DDL, the Kafka contract, metric names and the market-data DDL (`ref-*`). An entry is a `path`, optionally narrowed to one `section` by heading text, or a `glob`, which can `exclude` listed files. `ai-investigation-graph.md` is excluded: it describes the copilot's own graph, not how to operate FlowForge, and its chunks only added noise to retrieval. A path may not leave the repository.

Every corpus file except `README.md` starts with front matter:

```yaml
---
doc_id: incident-kafka-lag      # unique, ^[a-z0-9][a-z0-9._-]{0,127}$
title: "Incident: Kafka consumer lag is growing"
type: runbook                   # runbook | architecture | reference
tags: [incident, kafka, lag]    # ^[a-z0-9][a-z0-9-]{0,39}$, at most 20
version: 1
---
```

A document's `path` is relative to the corpus directory's parent, which is the repository root for `kb/`: for example `kb/runbooks/kafka-lag.md`, `docs/runbooks/raft-quorum-loss.md`, or `implementation/00E_CONTRACTS_REFERENCE.md#4. Error code catalog (REST/gRPC)` for a section. Inline documents are stored as `inline:<doc_id>`.

`kb_test/poison.md` is a prompt-injection fixture for 06.05 and 06.07. It is outside `kb/`, so a sync never ingests it.

## Chunking

1. **Headings.** The body splits at `#`, `##` and `###`. A `#` line inside a code fence is content, not a heading. The text is kept exactly: LangChain's `MarkdownHeaderTextSplitter` is not used because it drops blank lines and indentation. A part with only headings and no text is dropped.
2. **Size.** Each section is split by `RecursiveCharacterTextSplitter` into pieces of at most 800 characters with 100 of overlap, preferring paragraph, then line, then word boundaries.
3. **Section.** A chunk's section is its heading path below the title (`Diagnosis > Kafka`). It is the title for text before the first `##`, and `""` for text before any heading. The heading line stays in the chunk.

Chunks are numbered from 0 in reading order. Each one carries `{doc_id, title, path, version, section, chunk_index, type, tags, content_hash}`. `content_hash` is the SHA-256 of the text that gets embedded, which is `title\nsection\nchunk`, so the vector also matches on the title and section.

## Ingestion

`aiops.kb.ingest.ingest(docs, store, embedder, prune=…)` checks the embedding dimension first, then for each document:

- **Chunks:** only those whose `content_hash` changed or is new are embedded, in batches of 64, and upserted keyed by `(doc_id, chunk_idx)`. Unchanged chunks are not touched.
- **Document row:** rewritten only when its title, path, version, type, tags or body hash changed. A tag change does not re-embed anything; a title change re-embeds every chunk.
- **Trailing chunks:** chunks past the new end of the document are deleted, in the same transaction.

With `prune` (a full sync), every file-sourced document not in the corpus is deleted, its chunks with it. Inline documents are never pruned. So that a wrong path cannot empty the knowledge base, a full sync refuses to run when the corpus directory does not exist, when a `sources.yaml` glob matches no file (for example, `docs/` not mounted), or when it has no documents at all. Every document of a request is validated before the first write, so a refused request changes nothing.

Each run writes one `kb_ingest_runs` row with `docs_seen`, `docs_written`, `docs_deleted`, `chunks_inserted`, `chunks_updated`, `chunks_unchanged` and `chunks_deleted`. A run that fails is still recorded, with `status = failed` and the error. Ingestion logs counts only, never chunk text.

Ingestion is idempotent: a second run over an unchanged corpus writes nothing (`docs_written = chunks_inserted = chunks_updated = 0`). Chunk ids (`<doc_id>#<chunk_idx>`) are stable while a document is unchanged, so citations in stored reports stay resolvable until the document changes. Reports also snapshot the cited text (06.05).

**Entry points:**

| Command or route | Does |
|---|---|
| `make ai-kb-ingest` (`python -m aiops.kb.ingest --path kb/`) | Full sync of `kb/` into `AI_DB_URL` with the configured provider; prints the run as JSON. Compose's `ai-ops` runs it before serving, so every start is a safe re-run; if it fails, the service logs that and serves the knowledge base it already has. |
| `POST /ai/v1/knowledge/ingest` `{}` | Full sync of the corpus at `AI_KB_PATH` (503 when unset). |
| `POST /ai/v1/knowledge/ingest` `{paths: [...]}` | Upserts files or directories relative to `AI_KB_PATH`. A path may not leave it, and nothing is pruned. |
| `POST /ai/v1/knowledge/ingest` `{documents: [...]}` | Upserts inline documents (`doc_id, title, type, tags, version, content`). |
| `POST /ai/v1/knowledge/reindex` | Re-embeds every stored chunk with the current provider, e.g. after a model change. |

Within one process, ingests and reindexes run one at a time. The CLI and the service are not serialized with each other.

**A new embedding dimension** needs a migration that changes `kb_chunks.embedding` and clears the old vectors, which cannot be cast, then a full sync. The service refuses to start while the provider and the column disagree, and ingestion refuses before writing anything.

## Retrieval

`PgVectorRetriever(store, embedder, k=4, filter=KBFilter(type, tags, doc_id))` is a LangChain `BaseRetriever`. It is async only (`ainvoke`), because the stores are async.

**Hybrid ranking.** The store returns two rankings of its 50 best chunks, and the retriever fuses them by reciprocal rank (RRF, k = 20, chosen over the usual 60 and over 10 on the seed set):

- **dense:** cosine similarity of the embeddings (pgvector `<=>`, exact);
- **lexical:** the query's words against the chunk's title, section and text. In Postgres this is full-text search (`english` configuration, `ts_rank` over a generated `tsvector` with title weight A, section B and text D, normalized by length). In the in-memory store it is BM25.

The lexical ranking is the master spec's "lexical fallback" (FR-AI-04). It carries exact identifiers such as `STALE_ATTEMPT` and metric names, which a mock or small embedding misses. Chunks with equal scores share a rank, and ties are ordered by `doc_id` then `chunk_index`, so results are deterministic.

**Filters.** `type` must match, the document must have every tag in `tags`, and `doc_id` must match. Filters apply to both rankings.

**Results.** Each result is a `Document` whose `page_content` is the stored chunk and whose metadata is the chunk's metadata plus `citation: {doc_id, section, path, chunk_index, score}`. `score` is the fused score, scaled so that a chunk first in both rankings scores 1. `GET /ai/v1/knowledge/search?q=&tags=a,b&type=&doc_id=&limit=` returns the same hits as JSON. `flowforge_ai_retrieval_results` counts the results of each retrieval. When the embedding provider fails, the routes answer 503 `UNAVAILABLE` (the provider's message stays in the log); when its dimension does not match the column, 503 with the two dimensions.

**Untrusted text.** KB text is returned as stored. The decision (task 06.03 §4) is not to alter it at ingestion, but to mark it as untrusted data when it goes into a prompt (06.05).

## Evaluation

`services/aiops/eval/retrieval_seed.jsonl` holds 24 `{query, doc_id, section?}` pairs. A hit is the expected document, in the expected section or one of its subsections, among the top 3. Both stores use the deterministic `HashEmbedding`, and the threshold is 0.8 recall@3. Live embeddings are expected to do better.

| Ranking | recall@3 |
|---|---|
| Dense only (`HashEmbedding`) | 0.67 |
| Fused, in-memory store (BM25) | 0.83 (20/24), `test_recall_at_3_on_the_seed_set` |
| Fused, pgvector (full-text search) | 0.92 (22/24), `test_recall_at_3_on_pgvector` |

The Postgres ranking settings (weights and `ts_rank` with normalization 1) were the best of nine variants measured on this set, ranging from 0.75 to 0.92. When you add a note, add a query for it.

## Tests

- `test_kb_chunking.py`: front matter, heading-aware splitting, size bounds and overlap, metadata, manifest links and confinement.
- `test_kb_ingest.py`: idempotency, re-embedding only what changed, pruning, the run log, reindexing and the dimension guards.
- `test_kb_retriever.py`: filters, citations, ordering, fusion, the seed set and recall@3, and the poison fixture.
- `test_kb_api.py`: the three routes and their errors.
- `test_kb_integration.py` (Docker): the same behaviour on pgvector, plus the CLI.

## Limitations

- **Exact dense search:** it sorts every matching chunk, which is fine for the corpus's ~700 chunks. Past ~100k chunks, order by distance alone to use the HNSW index (with `hnsw.iterative_scan` under filters) and break ties in the caller.
- **The two lexical rankings differ** (Postgres full-text search versus BM25), so the in-memory store, used in tests and without `AI_DB_URL`, can rank differently from pgvector. Both are held to the same recall bar.
- **No MMR:** near-duplicate chunks can fill the top k.
- **Ingest and reindex run inside the request.** With a slow live embedding provider a full sync can take a while, so prefer the CLI for large corpora.
