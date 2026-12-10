"""The knowledge routes (task 06.03; 00E §10): ingest (inline, paths, full sync), search with
filters and citations, reindex, and their errors."""

from collections.abc import Sequence
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from aiops.api.app import create_app
from aiops.core.config import Settings
from aiops.core.errors import ProviderError
from aiops.db.store import MemoryInvestigationStore
from aiops.kb.store import MemoryKBStore
from aiops.providers.mock import HashEmbedding

KEY = "test-service-key"
AUTH = {"Authorization": f"Bearer {KEY}"}
NOTE = (
    "---\ndoc_id: {id}\ntitle: {id}\ntype: runbook\ntags: [incident, kafka]\nversion: 1\n---\n"
    "# T\n## Mitigation\n{body}\n"
)


def _corpus(root: Path) -> Path:
    kb = root / "kb"
    (kb / "runbooks").mkdir(parents=True)
    (kb / "runbooks" / "lag.md").write_text(NOTE.format(id="lag", body="consumer lag grows: restart the processor"))
    (kb / "runbooks" / "dlq.md").write_text(NOTE.format(id="dlq", body="dead letters spike on market.invalid"))
    return kb


@pytest.fixture
def kb() -> MemoryKBStore:
    return MemoryKBStore(384)


@pytest.fixture
def client(tmp_path: Path, kb: MemoryKBStore) -> TestClient:
    settings = Settings.load({"FF_AI_SERVICE_KEY": KEY, "AI_KB_PATH": str(_corpus(tmp_path))})
    return TestClient(create_app(settings, store=MemoryInvestigationStore(), kb=kb))


def _post(client: TestClient, path: str, body: object = None) -> dict[str, object]:
    resp = client.post(path, json=body if body is not None else {}, headers=AUTH)
    assert resp.status_code == 200, resp.text
    result: dict[str, object] = resp.json()
    return result


def test_knowledge_routes_need_the_service_key(client: TestClient) -> None:
    assert client.post("/ai/v1/knowledge/ingest", json={}).status_code == 401
    assert client.get("/ai/v1/knowledge/search?q=lag").status_code == 401
    assert client.post("/ai/v1/knowledge/reindex").status_code == 401


def test_full_sync_ingests_the_corpus_idempotently(client: TestClient, tmp_path: Path) -> None:
    first = _post(client, "/ai/v1/knowledge/ingest")
    assert (first["status"], first["docs_seen"], first["docs_written"], first["chunks_inserted"]) == (
        "completed",
        2,
        2,
        2,
    )
    again = _post(client, "/ai/v1/knowledge/ingest")
    assert (again["docs_written"], again["chunks_inserted"], again["chunks_updated"]) == (0, 0, 0)
    (tmp_path / "kb" / "runbooks" / "dlq.md").unlink()
    pruned = _post(client, "/ai/v1/knowledge/ingest")
    assert (pruned["docs_deleted"], pruned["chunks_deleted"]) == (1, 1)


def test_paths_and_inline_documents_are_upserted_without_pruning(client: TestClient, kb: MemoryKBStore) -> None:
    _post(client, "/ai/v1/knowledge/ingest")
    inline = {"doc_id": "note-x", "title": "X", "type": "reference", "tags": ["x"], "content": "# X\nsome text\n"}
    run = _post(client, "/ai/v1/knowledge/ingest", {"paths": ["runbooks/lag.md"], "documents": [inline]})
    assert (run["docs_seen"], run["docs_written"], run["docs_deleted"]) == (2, 1, 0)
    assert sorted(kb.documents) == ["dlq", "lag", "note-x"]
    assert kb.documents["note-x"].source_path == "inline:note-x"


def test_search_returns_cited_hits_and_honours_filters(client: TestClient) -> None:
    _post(client, "/ai/v1/knowledge/ingest")
    resp = client.get("/ai/v1/knowledge/search?q=consumer+lag+restart&limit=1", headers=AUTH)
    assert resp.status_code == 200, resp.text
    [hit] = resp.json()["items"]
    assert (hit["doc_id"], hit["section"], hit["path"], hit["chunk_index"]) == (
        "lag",
        "Mitigation",
        "kb/runbooks/lag.md",
        0,
    )
    assert 0 < hit["score"] <= 1
    assert "restart the processor" in hit["content"]
    for query, expected in [
        ("q=lag&type=architecture", []),
        ("q=lag&tags=incident,kafka", ["dlq", "lag"]),
        ("q=lag&tags=absent", []),
        ("q=lag&doc_id=dlq", ["dlq"]),
    ]:
        items = client.get(f"/ai/v1/knowledge/search?{query}&limit=10", headers=AUTH).json()["items"]
        assert sorted(i["doc_id"] for i in items) == expected, query


@pytest.mark.parametrize(
    "query",
    ["q=", "q=lag&limit=0", "q=lag&limit=51", "q=lag&type=novel", "q=lag&tags=Bad Tag", "q=lag&doc_id=Bad%20Id"],
)
def test_invalid_searches_are_400(client: TestClient, query: str) -> None:
    resp = client.get(f"/ai/v1/knowledge/search?{query}", headers=AUTH)
    assert resp.status_code == 400, resp.text
    assert resp.json()["error"]["code"] == "INVALID_ARGUMENT"


@pytest.mark.parametrize(
    "body",
    [
        {"paths": ["../outside.md"]},
        {"paths": ["/etc/passwd"]},
        {"paths": ["missing.md"]},
        {"documents": [{"doc_id": "Bad Id", "title": "t", "type": "runbook", "content": "x"}]},
        {"documents": [{"doc_id": "a", "title": "t", "type": "runbook"}]},
        {
            "paths": ["runbooks/lag.md"],
            "documents": [{"doc_id": "lag", "title": "t", "type": "runbook", "content": "x"}],
        },
        {"unknown": 1},
    ],
)
def test_invalid_ingests_are_400(client: TestClient, body: dict[str, object]) -> None:
    resp = client.post("/ai/v1/knowledge/ingest", json=body, headers=AUTH)
    assert resp.status_code == 400, resp.text
    assert resp.json()["error"]["code"] == "INVALID_ARGUMENT"


def test_without_a_corpus_only_inline_documents_can_be_ingested(kb: MemoryKBStore) -> None:
    c = TestClient(create_app(Settings.load({"FF_AI_SERVICE_KEY": KEY}), store=MemoryInvestigationStore(), kb=kb))
    resp = c.post("/ai/v1/knowledge/ingest", json={}, headers=AUTH)
    assert resp.status_code == 503
    assert "AI_KB_PATH" in resp.json()["error"]["message"]
    doc = {"doc_id": "a", "title": "A", "type": "runbook", "content": "# A\ntext\n"}
    assert c.post("/ai/v1/knowledge/ingest", json={"documents": [doc]}, headers=AUTH).status_code == 200


def test_reindex_re_embeds_every_chunk(client: TestClient) -> None:
    _post(client, "/ai/v1/knowledge/ingest")
    assert _post(client, "/ai/v1/knowledge/reindex") == {"chunks": 2}


def test_search_on_an_empty_knowledge_base_finds_nothing(client: TestClient) -> None:
    resp = client.get("/ai/v1/knowledge/search", params={"q": "kafka lag"}, headers=AUTH)
    assert resp.status_code == 200, resp.text
    assert resp.json() == {"items": []}


class DownEmbedding(HashEmbedding):
    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        raise ProviderError("upstream said: secret detail", provider="hash", retryable=True)


def test_an_embedding_outage_is_503_without_its_detail(tmp_path: Path) -> None:
    settings = Settings.load({"FF_AI_SERVICE_KEY": KEY, "AI_KB_PATH": str(_corpus(tmp_path))})
    app = create_app(settings, store=MemoryInvestigationStore(), kb=MemoryKBStore(384), embedder=DownEmbedding())
    resp = TestClient(app).get("/ai/v1/knowledge/search", params={"q": "lag"}, headers=AUTH)
    assert resp.status_code == 503, resp.text
    assert resp.json()["error"]["code"] == "UNAVAILABLE"
    assert "secret" not in resp.text


def test_a_dimension_mismatch_is_503_with_its_reason(tmp_path: Path) -> None:
    settings = Settings.load({"FF_AI_SERVICE_KEY": KEY, "AI_KB_PATH": str(_corpus(tmp_path))})
    app = create_app(settings, store=MemoryInvestigationStore(), kb=MemoryKBStore(384), embedder=HashEmbedding(8))
    resp = TestClient(app).post("/ai/v1/knowledge/reindex", json={}, headers=AUTH)
    assert resp.status_code == 503, resp.text
    assert "384" in resp.json()["error"]["message"]
