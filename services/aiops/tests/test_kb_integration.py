"""The knowledge base on pgvector (task 06.03 §8): migration 0002, idempotent ingest and pruning,
filters and citations, recall@3 on the seed set through Postgres full-text search, reindex, the
CLI and the dimension guard. Needs Docker: make ai-test-integration."""

import json
from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from psycopg_pool import AsyncConnectionPool
from testcontainers.community.postgres import PostgresContainer

from aiops.core.errors import DimensionMismatchError
from aiops.kb.ingest import ingest, load_corpus, main, reindex
from aiops.kb.models import DocMeta, KBFilter, SourceDoc
from aiops.kb.retriever import PgVectorRetriever
from aiops.kb.store import PGKBStore
from aiops.providers.mock import HashEmbedding

pytestmark = [pytest.mark.integration, pytest.mark.enable_socket]

PG_IMAGE = "pgvector/pgvector:0.8.7-pg16"
SERVICE_DIR = Path(__file__).resolve().parents[1]
REPO = SERVICE_DIR.parents[1]
SEED = SERVICE_DIR / "eval" / "retrieval_seed.jsonl"


@pytest.fixture(scope="module")
def dsn() -> Iterator[str]:
    with PostgresContainer(PG_IMAGE, driver=None) as pg:
        url = pg.get_connection_url()
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS vector")
        cfg = Config(str(SERVICE_DIR / "alembic.ini"))
        cfg.set_main_option("script_location", str(SERVICE_DIR / "migrations"))
        cfg.attributes["db_url"] = url
        command.upgrade(cfg, "head")
        yield url


@pytest.fixture
async def store(dsn: str) -> AsyncIterator[PGKBStore]:
    async with AsyncConnectionPool(dsn, min_size=1, max_size=2, open=False) as pool:
        async with pool.connection() as conn:
            await conn.execute("TRUNCATE kb_documents, kb_chunks, kb_ingest_runs")
        yield PGKBStore(pool)


def _doc(doc_id: str, body: str, *, type_: str = "runbook", tags: tuple[str, ...] = ("kafka",)) -> SourceDoc:
    meta = DocMeta.model_validate({"doc_id": doc_id, "title": doc_id, "type": type_, "tags": list(tags)})
    return SourceDoc(meta=meta, path=f"kb/{doc_id}.md", text=body)


A = "# A\nintro\n## Symptoms\nconsumer lag grows on market.ticks\n## Mitigation\nrestart the processor\n"
B = "# B\n## Diagnosis\nthe outbox backlog grows while kafka is down\n"


async def _rows(dsn: str, sql: str) -> list[tuple[object, ...]]:
    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        cur = await conn.execute(sql)
        return await cur.fetchall()


async def test_ingest_is_idempotent_and_prunes(store: PGKBStore, dsn: str) -> None:
    emb = HashEmbedding()
    first = await ingest([_doc("a", A), _doc("b", B, tags=("kafka", "outbox"))], store, emb, prune=True)
    assert (first.docs_written, first.chunks_inserted) == (2, 4)
    again = await ingest([_doc("a", A), _doc("b", B, tags=("kafka", "outbox"))], store, emb, prune=True)
    assert (again.docs_written, again.chunks_inserted, again.chunks_updated, again.chunks_unchanged) == (0, 0, 0, 4)
    edited = await ingest([_doc("a", A.replace("restart", "scale")), _doc("b", B)], store, emb, prune=True)
    assert (edited.docs_written, edited.chunks_updated, edited.chunks_unchanged) == (2, 1, 3)
    pruned = await ingest([_doc("a", A)], store, emb, prune=True)
    assert (pruned.docs_deleted, pruned.chunks_deleted) == (1, 1)
    assert await _rows(dsn, "SELECT doc_id, chunk_idx FROM kb_chunks ORDER BY 1, 2") == [("a", 0), ("a", 1), ("a", 2)]
    runs = await _rows(dsn, "SELECT status, docs_written, chunks_inserted FROM kb_ingest_runs ORDER BY started_at")
    assert runs == [("completed", 2, 4), ("completed", 0, 0), ("completed", 2, 0), ("completed", 1, 0)]
    [(chunk_id, metadata)] = await _rows(dsn, "SELECT chunk_id, metadata FROM kb_chunks WHERE chunk_idx = 2")
    assert chunk_id == "a#2"
    assert metadata == {"title": "a", "section": "Mitigation", "chunk_index": 2}


async def test_search_filters_and_cites(store: PGKBStore) -> None:
    emb = HashEmbedding()
    docs = [
        _doc("a", A),
        _doc("b", B, tags=("kafka", "outbox")),
        _doc("arch", "# Arch\n## Lag\nconsumer lag is measured per partition\n", type_="architecture", tags=()),
    ]
    await ingest(docs, store, emb, prune=True)
    r = PgVectorRetriever(store=store, embedder=emb, k=10)
    [top, *_] = await r.ainvoke("restart the processor")
    assert top.metadata["citation"] == {
        "doc_id": "a",
        "section": "Mitigation",
        "path": "kb/a.md",
        "chunk_index": 2,
        "score": top.metadata["citation"]["score"],
    }
    for flt, expected in [
        (KBFilter(type="architecture"), {"arch"}),
        (KBFilter(tags=["kafka", "outbox"]), {"b"}),
        (KBFilter(doc_id="a"), {"a"}),
        (KBFilter(tags=["absent"]), set()),
    ]:
        found = await PgVectorRetriever(store=store, embedder=emb, k=10, filter=flt).ainvoke("consumer lag outbox")
        assert {d.metadata["doc_id"] for d in found} == expected, flt
    lexical = await store.keyword_search("STALE_ATTEMPT outbox", 5, KBFilter())
    assert [h.doc_id for h in lexical] == ["b"]
    assert await store.keyword_search("the and of", 5, KBFilter()) == [], "stop words alone match nothing"


async def test_recall_at_3_on_pgvector(store: PGKBStore) -> None:
    emb = HashEmbedding()
    await ingest(load_corpus(REPO / "kb"), store, emb, prune=True)
    retriever = PgVectorRetriever(store=store, embedder=emb, k=3)
    pairs = [json.loads(line) for line in SEED.read_text().splitlines() if line.strip()]
    misses = []
    for p in pairs:
        top = await retriever.ainvoke(p["query"])
        want = p.get("section")
        if not any(
            d.metadata["doc_id"] in {p["doc_id"], *p.get("also", [])}
            and (want is None or d.metadata["section"] == want or d.metadata["section"].startswith(want + " > "))
            for d in top
        ):
            misses.append((p["query"], [(d.metadata["doc_id"], d.metadata["section"]) for d in top]))
    recall = 1 - len(misses) / len(pairs)
    assert recall >= 0.8, f"recall@3 = {recall:.2f}; misses: {misses}"


async def test_reindex_and_the_dimension_guard(store: PGKBStore, dsn: str) -> None:
    await ingest([_doc("a", A)], store, HashEmbedding(), prune=True)
    assert await reindex(store, HashEmbedding(), batch=2) == 3
    with pytest.raises(DimensionMismatchError, match="512"):
        await ingest([_doc("b", B)], store, HashEmbedding(512), prune=True)
    assert await _rows(dsn, "SELECT doc_id FROM kb_documents") == [("a",)]


def test_cli_syncs_a_corpus(
    dsn: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    kb = tmp_path / "kb"
    kb.mkdir()
    (kb / "a.md").write_text("---\ndoc_id: cli-a\ntitle: A\ntype: runbook\n---\n# A\ntext\n")
    monkeypatch.setenv("AI_DB_URL", dsn)
    assert main(["--path", str(kb)]) == 0
    out = json.loads(capsys.readouterr().out)
    assert (out["status"], out["docs_written"], out["source"]) == ("completed", 1, f"cli:{kb}")
    assert main(["--path", str(kb)]) == 0
    assert json.loads(capsys.readouterr().out)["docs_written"] == 0
    monkeypatch.delenv("AI_DB_URL")
    assert main(["--path", str(kb)]) == 1
    assert "AI_DB_URL" in capsys.readouterr().err
