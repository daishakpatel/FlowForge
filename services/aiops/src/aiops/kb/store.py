"""Knowledge-base persistence (task 06.03): kb_documents, kb_chunks and kb_ingest_runs (00E §13).

KBStore is the seam, like db.store.InvestigationStore: PGKBStore is pgvector's, MemoryKBStore
serves the unit tests and a service started without AI_DB_URL (dev only). Each offers two
rankings, which the retriever fuses: search (cosine similarity of the embeddings) and
keyword_search (lexical: BM25 in memory, Postgres full-text search on pgvector). Ties are ordered
by doc_id then chunk_index, so results are deterministic.
"""

import math
import re
from collections import Counter
from collections.abc import Sequence
from typing import Any, Protocol, runtime_checkable

from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool

from aiops.core.errors import DimensionMismatchError
from aiops.db.store import check_embedding_dimension
from aiops.kb.chunking import embed_text
from aiops.kb.models import Chunk, DocumentRow, Hit, IngestRun, KBFilter

# A stored chunk to re-embed: (doc_id, chunk_index, the text its vector is computed from).
ReindexRow = tuple[str, int, str]


@runtime_checkable
class KBStore(Protocol):
    async def check_dimension(self, dimension: int) -> None:
        """Raises DimensionMismatchError unless stored vectors have this dimension."""
        ...

    async def state(self, doc_id: str) -> tuple[DocumentRow | None, dict[int, str]]:
        """The stored document and its chunks' content hashes by chunk_index."""
        ...

    async def write(self, doc: DocumentRow, chunks: Sequence[tuple[Chunk, list[float]]], keep: int) -> None:
        """Upserts the document and the given chunks and deletes its chunks from index keep on,
        atomically."""
        ...

    async def file_documents(self) -> dict[str, int]:
        """Documents loaded from files (not inline:), with their chunk counts."""
        ...

    async def delete(self, doc_ids: Sequence[str]) -> None: ...

    async def search(self, vector: Sequence[float], k: int, flt: KBFilter) -> list[Hit]:
        """The k chunks most similar to vector; score is the cosine similarity."""
        ...

    async def keyword_search(self, query: str, k: int, flt: KBFilter) -> list[Hit]:
        """The k chunks that best match the query's words; score is the store's lexical rank."""
        ...

    async def record_run(self, run: IngestRun) -> None: ...

    async def reindex_page(self, after: tuple[str, int] | None, limit: int) -> list[ReindexRow]:
        """Stored chunks after the given (doc_id, chunk_index), in that order."""
        ...

    async def set_embeddings(self, rows: Sequence[tuple[str, int, list[float]]]) -> None: ...


_WORD = re.compile(r"[a-z0-9]+")


def words(text: str) -> list[str]:
    """Lower-cased runs of letters and digits: what the lexical ranking matches."""
    return _WORD.findall(text.lower())


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    na, nb = math.sqrt(sum(x * x for x in a)), math.sqrt(sum(x * x for x in b))
    return sum(x * y for x, y in zip(a, b, strict=True)) / (na * nb) if na and nb else 0.0


class MemoryKBStore:
    """KBStore in memory."""

    def __init__(self, dimension: int) -> None:
        self.dimension = dimension
        self.documents: dict[str, DocumentRow] = {}
        self.chunks: dict[tuple[str, int], Chunk] = {}
        self.vectors: dict[tuple[str, int], list[float]] = {}
        self.runs: list[IngestRun] = []

    async def check_dimension(self, dimension: int) -> None:
        if dimension != self.dimension:
            raise DimensionMismatchError(f"the embedding dimension is {dimension} but the store's is {self.dimension}")

    async def state(self, doc_id: str) -> tuple[DocumentRow | None, dict[int, str]]:
        hashes = {i: c.content_hash for (d, i), c in self.chunks.items() if d == doc_id}
        return self.documents.get(doc_id), hashes

    async def write(self, doc: DocumentRow, chunks: Sequence[tuple[Chunk, list[float]]], keep: int) -> None:
        self.documents[doc.doc_id] = doc
        for chunk, vector in chunks:
            self.chunks[(doc.doc_id, chunk.chunk_index)] = chunk
            self.vectors[(doc.doc_id, chunk.chunk_index)] = vector
        for key in [k for k in self.chunks if k[0] == doc.doc_id and k[1] >= keep]:
            del self.chunks[key], self.vectors[key]

    async def file_documents(self) -> dict[str, int]:
        counts = {d: 0 for d, row in self.documents.items() if not row.source_path.startswith("inline:")}
        for d, _ in self.chunks:
            if d in counts:
                counts[d] += 1
        return counts

    async def delete(self, doc_ids: Sequence[str]) -> None:
        for d in doc_ids:
            self.documents.pop(d, None)
        for key in [k for k in self.chunks if k[0] in doc_ids]:
            del self.chunks[key], self.vectors[key]

    def _filtered(self, flt: KBFilter) -> list[tuple[DocumentRow, Chunk]]:
        out = []
        for (doc_id, _), chunk in self.chunks.items():
            doc = self.documents[doc_id]
            type_ok = flt.type is None or doc.doc_type == flt.type
            if type_ok and (flt.doc_id is None or doc_id == flt.doc_id) and set(flt.tags) <= set(doc.tags):
                out.append((doc, chunk))
        return out

    @staticmethod
    def _top(scored: list[tuple[DocumentRow, Chunk, float]], k: int) -> list[Hit]:
        scored.sort(key=lambda t: (-t[2], t[1].doc_id, t[1].chunk_index))
        return [
            Hit(
                doc_id=c.doc_id,
                title=d.title,
                path=d.source_path,
                type=d.doc_type,
                tags=d.tags,
                version=d.version,
                section=c.section,
                chunk_index=c.chunk_index,
                content=c.content,
                content_hash=c.content_hash,
                score=score,
            )
            for d, c, score in scored[:k]
        ]

    async def search(self, vector: Sequence[float], k: int, flt: KBFilter) -> list[Hit]:
        scored = [(d, c, _cosine(vector, self.vectors[(c.doc_id, c.chunk_index)])) for d, c in self._filtered(flt)]
        return self._top(scored, k)

    async def keyword_search(self, query: str, k: int, flt: KBFilter) -> list[Hit]:
        """Okapi BM25 (k1 1.2, b 0.75) over each chunk's title, section and text."""
        terms = set(words(query))
        if not terms or not self.chunks:
            return []
        docs = {key: Counter(words(c.embed_text)) for key, c in self.chunks.items()}
        n = len(docs)
        avg = sum(sum(tf.values()) for tf in docs.values()) / n
        df = Counter(t for tf in docs.values() for t in terms & tf.keys())
        idf = {t: math.log(1 + (n - df[t] + 0.5) / (df[t] + 0.5)) for t in terms}
        scored = []
        for d, c in self._filtered(flt):
            tf = docs[(c.doc_id, c.chunk_index)]
            norm = 1.2 * (0.25 + 0.75 * sum(tf.values()) / avg)
            score = sum(idf[t] * tf[t] * 2.2 / (tf[t] + norm) for t in terms if t in tf)
            if score > 0:
                scored.append((d, c, score))
        return self._top(scored, k)

    async def record_run(self, run: IngestRun) -> None:
        self.runs.append(run)

    async def reindex_page(self, after: tuple[str, int] | None, limit: int) -> list[ReindexRow]:
        keys = sorted(k for k in self.chunks if after is None or k > after)[:limit]
        return [(d, i, self.chunks[(d, i)].embed_text) for d, i in keys]

    async def set_embeddings(self, rows: Sequence[tuple[str, int, list[float]]]) -> None:
        for d, i, v in rows:
            self.vectors[(d, i)] = v


def _vec(v: Sequence[float]) -> str:
    """pgvector's text form; repr keeps every float's precision."""
    return "[" + ",".join(repr(float(x)) for x in v) + "]"


_UPSERT_DOC = """
INSERT INTO kb_documents (doc_id, title, source_path, version, content_hash, doc_type, tags, updated_at)
VALUES (%(doc_id)s, %(title)s, %(source_path)s, %(version)s, %(content_hash)s, %(doc_type)s, %(tags)s, now())
ON CONFLICT (doc_id) DO UPDATE SET title = EXCLUDED.title, source_path = EXCLUDED.source_path,
  version = EXCLUDED.version, content_hash = EXCLUDED.content_hash, doc_type = EXCLUDED.doc_type,
  tags = EXCLUDED.tags, updated_at = now()
"""
_UPSERT_CHUNK = """
INSERT INTO kb_chunks (chunk_id, doc_id, section, chunk_idx, content, content_hash, embedding, metadata)
VALUES (%(chunk_id)s, %(doc_id)s, %(section)s, %(chunk_idx)s, %(content)s, %(content_hash)s,
        %(embedding)s::vector, %(metadata)s)
ON CONFLICT (doc_id, chunk_idx) DO UPDATE SET section = EXCLUDED.section, content = EXCLUDED.content,
  content_hash = EXCLUDED.content_hash, embedding = EXCLUDED.embedding, metadata = EXCLUDED.metadata
"""
# Exact search: ORDER BY distance plus the tie-breakers sorts every matching chunk rather than
# walking the HNSW index. shortcut: fine for the corpus's few thousand chunks; past ~100k order by
# distance alone (the index) with hnsw.iterative_scan, and break ties in the caller.
_SEARCH = """
SELECT c.doc_id, d.title, d.source_path AS path, d.doc_type AS type, d.tags, d.version, c.section,
       c.chunk_idx AS chunk_index, c.content, c.content_hash,
       1 - (c.embedding <=> %(v)s::vector) AS score
FROM kb_chunks c JOIN kb_documents d USING (doc_id)
WHERE (%(type)s::text IS NULL OR d.doc_type = %(type)s)
  AND d.tags @> %(tags)s::text[]
  AND (%(doc_id)s::text IS NULL OR c.doc_id = %(doc_id)s)
ORDER BY c.embedding <=> %(v)s::vector, c.doc_id, c.chunk_idx
LIMIT %(k)s
"""
# Lexical ranking: any of the query's words (stemmed, stop words dropped by the 'english'
# configuration), ranked by ts_rank over the weighted tsv (title A, section B, text D), normalized
# by 1 + log(length) (flag 1). Measured on the seed set: the best of ts_rank/ts_rank_cd, with and
# without weights and normalization (docs/architecture/ai-kb.md).
_KEYWORD_SEARCH = """
SELECT c.doc_id, d.title, d.source_path AS path, d.doc_type AS type, d.tags, d.version, c.section,
       c.chunk_idx AS chunk_index, c.content, c.content_hash, ts_rank(c.tsv, q, 1) AS score
FROM kb_chunks c JOIN kb_documents d USING (doc_id), to_tsquery('english', %(q)s) q
WHERE c.tsv @@ q
  AND (%(type)s::text IS NULL OR d.doc_type = %(type)s)
  AND d.tags @> %(tags)s::text[]
  AND (%(doc_id)s::text IS NULL OR c.doc_id = %(doc_id)s)
ORDER BY score DESC, c.doc_id, c.chunk_idx
LIMIT %(k)s
"""
_RECORD_RUN = """
INSERT INTO kb_ingest_runs (id, source, status, docs_seen, docs_written, docs_deleted, chunks_inserted,
  chunks_updated, chunks_unchanged, chunks_deleted, error, started_at, finished_at)
VALUES (%(id)s, %(source)s, %(status)s, %(docs_seen)s, %(docs_written)s, %(docs_deleted)s, %(chunks_inserted)s,
  %(chunks_updated)s, %(chunks_unchanged)s, %(chunks_deleted)s, %(error)s, %(started_at)s, %(finished_at)s)
"""


class PGKBStore:
    """KBStore on the aiops database (pgvector)."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def check_dimension(self, dimension: int) -> None:
        async with self._pool.connection() as conn:
            await check_embedding_dimension(conn, dimension)

    async def state(self, doc_id: str) -> tuple[DocumentRow | None, dict[int, str]]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                "SELECT doc_id, title, source_path, version, content_hash, doc_type, tags "
                "FROM kb_documents WHERE doc_id = %s",
                (doc_id,),
            )
            row = await cur.fetchone()
            await cur.execute("SELECT chunk_idx, content_hash FROM kb_chunks WHERE doc_id = %s", (doc_id,))
            hashes = {r["chunk_idx"]: r["content_hash"] for r in await cur.fetchall()}
        return (DocumentRow.model_validate({**row, "tags": tuple(row["tags"])}) if row else None), hashes

    async def write(self, doc: DocumentRow, chunks: Sequence[tuple[Chunk, list[float]]], keep: int) -> None:
        async with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            await cur.execute(_UPSERT_DOC, {**doc.model_dump(), "tags": list(doc.tags)})
            await cur.executemany(
                _UPSERT_CHUNK,
                [
                    {
                        "chunk_id": f"{doc.doc_id}#{c.chunk_index}",
                        "doc_id": doc.doc_id,
                        "section": c.section,
                        "chunk_idx": c.chunk_index,
                        "content": c.content,
                        "content_hash": c.content_hash,
                        "embedding": _vec(v),
                        # title feeds the generated tsv column; it is part of the content hash too.
                        "metadata": Jsonb({"title": doc.title, "section": c.section, "chunk_index": c.chunk_index}),
                    }
                    for c, v in chunks
                ],
            )
            await cur.execute("DELETE FROM kb_chunks WHERE doc_id = %s AND chunk_idx >= %s", (doc.doc_id, keep))

    async def file_documents(self) -> dict[str, int]:
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT d.doc_id, count(c.chunk_idx) FROM kb_documents d LEFT JOIN kb_chunks c USING (doc_id) "
                "WHERE d.source_path NOT LIKE 'inline:%%' GROUP BY d.doc_id"
            )
            return {r[0]: r[1] for r in await cur.fetchall()}

    async def delete(self, doc_ids: Sequence[str]) -> None:
        async with self._pool.connection() as conn:
            await conn.execute("DELETE FROM kb_documents WHERE doc_id = ANY(%s)", (list(doc_ids),))

    async def search(self, vector: Sequence[float], k: int, flt: KBFilter) -> list[Hit]:
        params: dict[str, Any] = {"v": _vec(vector), "k": k, "type": flt.type, "tags": flt.tags, "doc_id": flt.doc_id}
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_SEARCH, params)
            rows = await cur.fetchall()
        return [Hit.model_validate({**r, "tags": tuple(r["tags"])}) for r in rows]

    async def keyword_search(self, query: str, k: int, flt: KBFilter) -> list[Hit]:
        terms = sorted(set(words(query)))  # letters and digits only: safe inside to_tsquery
        if not terms:
            return []
        params: dict[str, Any] = {
            "q": " | ".join(terms),
            "k": k,
            "type": flt.type,
            "tags": flt.tags,
            "doc_id": flt.doc_id,
        }
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_KEYWORD_SEARCH, params)
            rows = await cur.fetchall()
        return [Hit.model_validate({**r, "tags": tuple(r["tags"])}) for r in rows]

    async def record_run(self, run: IngestRun) -> None:
        async with self._pool.connection() as conn:
            await conn.execute(_RECORD_RUN, run.model_dump())

    async def reindex_page(self, after: tuple[str, int] | None, limit: int) -> list[ReindexRow]:
        doc_id, idx = after or ("", -1)
        async with self._pool.connection() as conn:
            cur = await conn.execute(
                "SELECT c.doc_id, c.chunk_idx, d.title, c.section, c.content FROM kb_chunks c "
                "JOIN kb_documents d USING (doc_id) WHERE (c.doc_id, c.chunk_idx) > (%s, %s) "
                "ORDER BY c.doc_id, c.chunk_idx LIMIT %s",
                (doc_id, idx, limit),
            )
            return [(r[0], r[1], embed_text(r[2], r[3], r[4])) for r in await cur.fetchall()]

    async def set_embeddings(self, rows: Sequence[tuple[str, int, list[float]]]) -> None:
        async with self._pool.connection() as conn, conn.transaction(), conn.cursor() as cur:
            await cur.executemany(
                "UPDATE kb_chunks SET embedding = %s::vector WHERE doc_id = %s AND chunk_idx = %s",
                [(_vec(v), d, i) for d, i, v in rows],
            )
