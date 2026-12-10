"""PgVectorRetriever (task 06.03): a LangChain retriever over the knowledge base.

Hybrid: the store's two rankings, cosine similarity over pgvector and lexical (full-text search),
each over the CANDIDATES best chunks, are fused by reciprocal rank (RRF, k = RRF_K = 20). Lexical ranking
is the master spec's "lexical fallback" (FR-AI-04): it carries exact identifiers (metric names,
error codes) that a mock or small embedding misses. Equal scores share a rank, so equal chunks
tie, and ties are ordered by doc_id then chunk_index. Filters (document type, tags, doc_id) apply
to both rankings. MMR is not implemented. Each Document's metadata is
the chunk's (doc_id, title, path, version, section, chunk_index, type, tags, content_hash) plus a
citation {doc_id, section, path, chunk_index, score}; score is the fused score scaled so that a
chunk first in both rankings scores 1. KB text is returned as stored: callers mark
it untrusted when it goes into a prompt (06.05).

Async only (ainvoke): the stores are async, and a sync call inside the service's event loop could
not run them.
"""

from collections import defaultdict
from collections.abc import Sequence
from typing import Any

from langchain_core.callbacks import AsyncCallbackManagerForRetrieverRun, CallbackManagerForRetrieverRun
from langchain_core.documents import Document
from langchain_core.retrievers import BaseRetriever
from pydantic import ConfigDict, Field

from aiops.core.metrics import Metrics
from aiops.kb.models import Hit, KBFilter
from aiops.kb.store import KBStore
from aiops.providers.base import EmbeddingProvider

MAX_K = 50
CANDIDATES = 50  # per ranking, before fusion
RRF_K = 20  # measured on the seed set: 20 beat 60 and 10 on both stores (docs/architecture/ai-kb.md)
_Key = tuple[str, int]


def _ranks(hits: Sequence[Hit]) -> dict[_Key, int]:
    """Competition ranks (0-based): hits with equal scores share the first one's rank."""
    ranks: dict[_Key, int] = {}
    rank, previous = 0, None
    for i, h in enumerate(hits):
        if h.score != previous:
            rank, previous = i, h.score
        ranks[(h.doc_id, h.chunk_index)] = rank
    return ranks


def fuse(rankings: Sequence[Sequence[Hit]], k: int) -> list[Hit]:
    """Reciprocal-rank fusion of rankings (each best first), the k best, scored in (0, 1]."""
    hits: dict[_Key, Hit] = {}
    fused: defaultdict[_Key, float] = defaultdict(float)
    for ranking in rankings:
        for key, rank in _ranks(ranking).items():
            fused[key] += 1 / (RRF_K + rank + 1)
        hits.update(((h.doc_id, h.chunk_index), h) for h in ranking)
    best = len(rankings) / (RRF_K + 1)
    order = sorted(fused, key=lambda key: (-fused[key], key))[:k]
    return [hits[key].model_copy(update={"score": fused[key] / best}) for key in order]


def to_document(hit: Hit) -> Document:
    citation = {
        "doc_id": hit.doc_id,
        "section": hit.section,
        "path": hit.path,
        "chunk_index": hit.chunk_index,
        "score": hit.score,
    }
    metadata: dict[str, Any] = {
        "doc_id": hit.doc_id,
        "title": hit.title,
        "path": hit.path,
        "version": hit.version,
        "section": hit.section,
        "chunk_index": hit.chunk_index,
        "type": hit.type,
        "tags": list(hit.tags),
        "content_hash": hit.content_hash,
        "citation": citation,
    }
    return Document(page_content=hit.content, metadata=metadata)


class PgVectorRetriever(BaseRetriever):
    """The k chunks most similar to the query that pass filter."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    store: KBStore
    embedder: EmbeddingProvider
    k: int = Field(4, ge=1, le=MAX_K)
    filter: KBFilter = Field(default_factory=KBFilter)
    metrics: Metrics | None = None

    def _get_relevant_documents(self, query: str, *, run_manager: CallbackManagerForRetrieverRun) -> list[Document]:
        raise NotImplementedError("PgVectorRetriever is async: use ainvoke")

    async def _aget_relevant_documents(
        self, query: str, *, run_manager: AsyncCallbackManagerForRetrieverRun
    ) -> list[Document]:
        return [to_document(h) for h in await self.hits(query)]

    async def hits(self, query: str) -> list[Hit]:
        """The k best chunks as Hits (what the search endpoint returns)."""
        [vector] = await self.embedder.embed([query])
        # A query with no words embeds to zeros, whose cosine is undefined: nothing is similar.
        dense = await self.store.search(vector, CANDIDATES, self.filter) if any(vector) else []
        lexical = await self.store.keyword_search(query, CANDIDATES, self.filter)
        hits = fuse([dense, lexical], self.k)
        if self.metrics is not None:
            self.metrics.retrieval_results.observe(len(hits))
        return hits
