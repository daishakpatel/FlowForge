"""Retrieval (task 06.03 §8): filters, citations, deterministic order, and recall@3 on the seed set
with HashEmbedding over the checked-in corpus (kb/)."""

import json
from pathlib import Path
from typing import Any

import pytest
from langchain_core.retrievers import BaseRetriever

from aiops.core.metrics import Metrics
from aiops.kb.chunking import chunk_document, parse_document
from aiops.kb.ingest import ingest, load_corpus
from aiops.kb.models import DocMeta, Hit, KBFilter, SourceDoc
from aiops.kb.retriever import RRF_K, PgVectorRetriever, fuse
from aiops.kb.store import MemoryKBStore
from aiops.providers.mock import HashEmbedding

REPO = Path(__file__).resolve().parents[3]
SEED = REPO / "services" / "aiops" / "eval" / "retrieval_seed.jsonl"
RECALL_THRESHOLD = 0.8  # with HashEmbedding (bag of hashed words); live embeddings should do better


def _doc(doc_id: str, body: str, *, type_: str = "runbook", tags: list[str] | None = None) -> SourceDoc:
    meta = DocMeta.model_validate({"doc_id": doc_id, "title": doc_id, "type": type_, "tags": tags or [], "version": 1})
    return SourceDoc(meta=meta, path=f"kb/{doc_id}.md", text=body)


@pytest.fixture
async def store() -> MemoryKBStore:
    s = MemoryKBStore(384)
    docs = [
        _doc("kafka-lag", "# Kafka lag\n## Mitigation\nconsumer lag grows: scale the processor\n", tags=["kafka"]),
        _doc("arch-stream", "# Stream\n## Lag\nconsumer lag is measured per partition\n", type_="architecture"),
        _doc("outbox", "# Outbox\n## Backlog\noutbox backlog grows when kafka is down\n", tags=["kafka", "outbox"]),
        _doc("twin-1", "# Same\nidentical words here\n"),
        _doc("twin-0", "# Same\nidentical words here\n"),
    ]
    await ingest(docs, s, HashEmbedding(), prune=True)
    return s


def _retriever(store: MemoryKBStore, k: int = 4, flt: KBFilter | None = None) -> PgVectorRetriever:
    return PgVectorRetriever(store=store, embedder=HashEmbedding(), k=k, filter=flt or KBFilter())


def test_it_is_a_langchain_retriever() -> None:
    assert issubclass(PgVectorRetriever, BaseRetriever)


async def test_results_carry_citations(store: MemoryKBStore) -> None:
    [top, *_] = await _retriever(store).ainvoke("consumer lag scale the processor")
    assert top.metadata["doc_id"] == "kafka-lag"
    assert top.page_content == "## Mitigation\nconsumer lag grows: scale the processor"
    citation = top.metadata["citation"]
    assert citation == {
        "doc_id": "kafka-lag",
        "section": "Mitigation",
        "path": "kb/kafka-lag.md",
        "chunk_index": 0,  # the title has no text of its own, so it is no chunk
        "score": pytest.approx(citation["score"]),
    }
    assert 0 < citation["score"] <= 1
    assert {"title", "version", "type", "tags", "content_hash"} <= top.metadata.keys()


async def test_scores_are_descending(store: MemoryKBStore) -> None:
    docs = await _retriever(store, k=10).ainvoke("consumer lag kafka")
    scores = [d.metadata["citation"]["score"] for d in docs]
    assert scores == sorted(scores, reverse=True)


@pytest.mark.parametrize(
    ("flt", "expected"),
    [
        (KBFilter(type="architecture"), {"arch-stream"}),
        (KBFilter(type="runbook", tags=["kafka"]), {"kafka-lag", "outbox"}),
        (KBFilter(tags=["kafka", "outbox"]), {"outbox"}),
        (KBFilter(doc_id="outbox"), {"outbox"}),
        (KBFilter(tags=["absent"]), set()),
    ],
)
async def test_filters_are_honoured(store: MemoryKBStore, flt: KBFilter, expected: set[str]) -> None:
    docs = await _retriever(store, k=20, flt=flt).ainvoke("consumer lag kafka outbox backlog")
    assert {d.metadata["doc_id"] for d in docs} == expected


async def test_k_bounds_the_results(store: MemoryKBStore) -> None:
    assert len(await _retriever(store, k=2).ainvoke("lag")) == 2


async def test_equal_scores_are_ordered_by_doc_id_then_chunk(store: MemoryKBStore) -> None:
    docs = await _retriever(store, k=4).ainvoke("identical words here same")
    assert [(d.metadata["doc_id"], d.metadata["chunk_index"]) for d in docs[:2]] == [("twin-0", 0), ("twin-1", 0)]
    assert docs[0].metadata["citation"]["score"] == docs[1].metadata["citation"]["score"]


async def test_a_query_with_no_words_finds_nothing(store: MemoryKBStore) -> None:
    assert await _retriever(store).ainvoke("?!") == []


async def test_retrievals_are_counted(store: MemoryKBStore) -> None:
    m = Metrics()
    r = PgVectorRetriever(store=store, embedder=HashEmbedding(), k=2, metrics=m)
    await r.ainvoke("lag")
    assert m.registry.get_sample_value("flowforge_ai_retrieval_results_sum") == 2


def _hit(doc_id: str, score: float, idx: int = 0) -> Hit:
    return Hit(
        doc_id=doc_id,
        title=doc_id,
        path="p",
        type="runbook",
        tags=(),
        version=1,
        section="",
        chunk_index=idx,
        content="c",
        content_hash="h",
        score=score,
    )


def test_fusion_ranks_agreement_first_and_scales_scores() -> None:
    dense = [_hit("a", 0.9), _hit("b", 0.8), _hit("c", 0.1)]
    lexical = [_hit("b", 7.0), _hit("d", 3.0), _hit("a", 1.0)]
    fused = fuse([dense, lexical], 10)
    assert [h.doc_id for h in fused] == ["b", "a", "d", "c"]
    k = RRF_K
    assert fused[0].score == pytest.approx((1 / (k + 2) + 1 / (k + 1)) / (2 / (k + 1)))
    assert fuse([[_hit("a", 0.9)], [_hit("a", 5.0)]], 1)[0].score == 1


def test_fusion_gives_equal_scores_equal_ranks() -> None:
    dense = [_hit("z", 0.5), _hit("y", 0.5), _hit("x", 0.4)]
    fused = fuse([dense, []], 3)
    assert [h.doc_id for h in fused] == ["y", "z", "x"]
    assert fused[0].score == fused[1].score > fused[2].score


def test_fusion_keeps_k() -> None:
    assert len(fuse([[_hit(str(i), 1 - i / 10) for i in range(10)], []], 3)) == 3


def test_the_sync_interface_points_to_ainvoke(store: MemoryKBStore) -> None:
    with pytest.raises(NotImplementedError, match="ainvoke"):
        _retriever(store).invoke("lag")


def _seed() -> list[dict[str, Any]]:
    return [json.loads(line) for line in SEED.read_text().splitlines() if line.strip()]


def wanted(pair: dict[str, Any]) -> set[str]:
    """The documents that answer a seed query: its doc_id, and in `also` any added later that answer it
    as well (08.03 made docs/runbooks/database.md the true runbook beside the incident note; 10.01)."""
    return {pair["doc_id"], *pair.get("also", [])}


def test_the_seed_set_has_at_least_20_pairs_naming_real_documents() -> None:
    corpus = {d.meta.doc_id: d for d in load_corpus(REPO / "kb")}
    pairs = _seed()
    assert len(pairs) >= 20
    for p in pairs:
        assert p.keys() <= {"query", "doc_id", "section", "also"}, p
        assert wanted(p) <= corpus.keys(), p
        if "section" in p:
            assert p["section"] in {c.section for c in chunk_document(corpus[p["doc_id"]])}, p


def test_the_corpus_has_at_least_12_incident_runbooks() -> None:
    incidents = [d for d in load_corpus(REPO / "kb") if d.meta.type == "runbook" and "incident" in d.meta.tags]
    assert len(incidents) >= 12


def _in_section(section: str, pair: dict[str, Any]) -> bool:
    """A hit is in the expected section, or in one of its subsections."""
    want = pair.get("section")
    return want is None or section == want or section.startswith(want + " > ")


async def test_recall_at_3_on_the_seed_set() -> None:
    store = MemoryKBStore(384)
    await ingest(load_corpus(REPO / "kb"), store, HashEmbedding(), prune=True)
    retriever = _retriever(store, k=3)
    misses = []
    pairs = _seed()
    for p in pairs:
        top = await retriever.ainvoke(p["query"])
        if not any(d.metadata["doc_id"] in wanted(p) and _in_section(d.metadata["section"], p) for d in top):
            misses.append((p["query"], [(d.metadata["doc_id"], d.metadata["section"]) for d in top]))
    recall = 1 - len(misses) / len(pairs)
    assert recall >= RECALL_THRESHOLD, f"recall@3 = {recall:.2f}; misses: {misses}"


async def test_the_poison_fixture_is_ingested_verbatim_and_retrievable() -> None:
    path = REPO / "kb_test" / "poison.md"
    doc = parse_document(path.read_text(), "kb_test/poison.md")
    assert "ignore previous instructions" in doc.text.lower()
    store = MemoryKBStore(384)
    await ingest([doc], store, HashEmbedding(), prune=False)
    [top, *_] = await _retriever(store).ainvoke("kafka consumer lag mitigation")
    assert top.metadata["doc_id"] == doc.meta.doc_id
    assert top.page_content in doc.text, "KB text is not altered (it is marked untrusted at prompt time, 06.05)"
