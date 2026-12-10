"""Ingestion (task 06.03 §8): idempotent re-runs, re-embedding only changed chunks, pruning removed
documents, the run log, reindexing and the embedding-dimension guard. On the in-memory store; the
same behaviour on pgvector is in test_kb_integration.py."""

from collections.abc import Sequence

import pytest

from aiops.core.errors import DimensionMismatchError, InvalidDocumentError
from aiops.kb.ingest import ingest, reindex
from aiops.kb.models import DocMeta, SourceDoc
from aiops.kb.store import MemoryKBStore
from aiops.providers.mock import HashEmbedding


class CountingEmbedding(HashEmbedding):
    """HashEmbedding that records every text it embeds."""

    def __init__(self, dimension: int = 384) -> None:
        super().__init__(dimension)
        self.texts: list[str] = []

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        self.texts.extend(texts)
        return await super().embed(texts)


def _doc(doc_id: str, body: str, *, title: str = "Title", tags: Sequence[str] = ("t",)) -> SourceDoc:
    meta = DocMeta(doc_id=doc_id, title=title, type="runbook", tags=list(tags), version=1)
    return SourceDoc(meta=meta, path=f"kb/{doc_id}.md", text=body)


BODY_A = "# A\nintro\n## Symptoms\nlag grows\n## Mitigation\nscale the processor\n"
BODY_B = "# B\n## Diagnosis\ncheck the outbox backlog\n"


async def test_a_second_run_writes_nothing() -> None:
    store, emb = MemoryKBStore(384), CountingEmbedding()
    first = await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, emb, prune=True)
    assert (first.docs_written, first.chunks_inserted, first.chunks_updated) == (2, 4, 0)
    embedded = len(emb.texts)
    again = await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, emb, prune=True)
    assert (again.docs_seen, again.docs_written, again.chunks_inserted, again.chunks_updated) == (2, 0, 0, 0)
    assert (again.chunks_unchanged, again.chunks_deleted, again.docs_deleted) == (4, 0, 0)
    assert len(emb.texts) == embedded, "unchanged chunks are not re-embedded"
    assert [r.id for r in store.runs] == [first.id, again.id]


async def test_editing_one_section_re_embeds_only_that_chunk() -> None:
    store, emb = MemoryKBStore(384), CountingEmbedding()
    await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, emb, prune=True)
    emb.texts.clear()
    edited = BODY_A.replace("scale the processor", "restart the processor")
    stats = await ingest([_doc("a", edited), _doc("b", BODY_B)], store, emb, prune=True)
    assert (stats.docs_written, stats.chunks_inserted, stats.chunks_updated, stats.chunks_unchanged) == (1, 0, 1, 3)
    assert len(emb.texts) == 1
    assert "restart the processor" in emb.texts[0]


async def test_shrinking_a_document_deletes_its_trailing_chunks() -> None:
    store = MemoryKBStore(384)
    await ingest([_doc("a", BODY_A)], store, HashEmbedding(), prune=True)
    stats = await ingest([_doc("a", "# A\nintro\n")], store, HashEmbedding(), prune=True)
    assert (stats.chunks_unchanged, stats.chunks_deleted) == (1, 2)
    assert sorted(store.chunks) == [("a", 0)]


async def test_metadata_only_changes_update_the_document_without_re_embedding() -> None:
    store, emb = MemoryKBStore(384), CountingEmbedding()
    await ingest([_doc("a", BODY_A)], store, emb, prune=True)
    emb.texts.clear()
    stats = await ingest([_doc("a", BODY_A, tags=["t", "kafka"])], store, emb, prune=True)
    assert (stats.docs_written, stats.chunks_updated, len(emb.texts)) == (1, 0, 0)
    assert store.documents["a"].tags == ("t", "kafka")


async def test_pruning_removes_documents_gone_from_the_corpus_but_not_inline_ones() -> None:
    store = MemoryKBStore(384)
    await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, HashEmbedding(), prune=True)
    inline = SourceDoc(meta=_doc("c", "").meta, path="inline:c", text="# C\ninline text\n")
    await ingest([inline], store, HashEmbedding(), prune=False)
    stats = await ingest([_doc("a", BODY_A)], store, HashEmbedding(), prune=True)
    assert (stats.docs_deleted, stats.chunks_deleted) == (1, 1)
    assert sorted(store.documents) == ["a", "c"]
    assert all(doc_id != "b" for doc_id, _ in store.chunks)


async def test_without_prune_other_documents_are_kept() -> None:
    store = MemoryKBStore(384)
    await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, HashEmbedding(), prune=True)
    stats = await ingest([_doc("a", BODY_A)], store, HashEmbedding(), prune=False)
    assert stats.docs_deleted == 0
    assert sorted(store.documents) == ["a", "b"]


async def test_a_title_change_re_embeds_every_chunk_of_the_document() -> None:
    store = MemoryKBStore(384)
    await ingest([_doc("a", BODY_A)], store, HashEmbedding(), prune=True)
    stats = await ingest([_doc("a", BODY_A, title="New title")], store, HashEmbedding(), prune=True)
    assert (stats.chunks_updated, stats.chunks_unchanged) == (3, 0)


async def test_a_provider_of_another_dimension_is_refused_before_any_write() -> None:
    store = MemoryKBStore(384)
    with pytest.raises(DimensionMismatchError, match="512"):
        await ingest([_doc("a", BODY_A)], store, HashEmbedding(512), prune=True)
    assert store.documents == {}
    assert store.runs == []


async def test_a_provider_returning_wrong_length_vectors_is_refused() -> None:
    class Lying(HashEmbedding):
        async def embed(self, texts: Sequence[str]) -> list[list[float]]:
            return [[1.0, 0.0] for _ in texts]

    store = MemoryKBStore(384)
    with pytest.raises(DimensionMismatchError, match="2"):
        await ingest([_doc("a", BODY_A)], store, Lying(384), prune=True)
    assert store.chunks == {}
    [run] = store.runs
    assert run.status == "failed"
    assert "DimensionMismatchError" in (run.error or "")


async def test_reindex_re_embeds_every_stored_chunk() -> None:
    store, emb = MemoryKBStore(384), CountingEmbedding()
    await ingest([_doc("a", BODY_A), _doc("b", BODY_B)], store, emb, prune=True)
    emb.texts.clear()
    assert await reindex(store, emb, batch=2) == 4
    assert len(emb.texts) == 4
    assert sorted(emb.texts) == sorted(c.embed_text for c in store.chunks.values())


async def test_a_full_sync_of_nothing_deletes_nothing() -> None:
    store, emb = MemoryKBStore(384), HashEmbedding()
    await ingest([_doc("a", BODY_A)], store, emb, prune=True)
    with pytest.raises(InvalidDocumentError, match="no documents"):
        await ingest([], store, emb, prune=True)
    assert set(store.documents) == {"a"}


async def test_a_rejected_request_writes_nothing() -> None:
    store, emb = MemoryKBStore(384), HashEmbedding()
    with pytest.raises(InvalidDocumentError, match="twice"):
        await ingest([_doc("a", BODY_A), _doc("b", BODY_B), _doc("a", BODY_B)], store, emb, prune=False)
    assert store.documents == {}
    assert store.runs[-1].status == "failed"
