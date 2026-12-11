"""Runs one incident fixture (eval/incidents/*.json) through the investigation graph offline
(task 06.07; the fixture format is 06.05's): FlowForge is the fixture's canned internal-API
responses behind httpx.MockTransport, so no socket is opened, and the knowledge base is in memory.

The eval suite (aiops.eval.run) and the golden incident tests (tests/test_graph_incidents.py)
both serve fixtures through here.
"""

import copy
from collections.abc import Callable, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import httpx

from aiops.core.metrics import Metrics
from aiops.eval.metrics import Observation
from aiops.graph.graph import run_investigation
from aiops.graph.nodes import Deps
from aiops.kb.ingest import ingest, load_corpus
from aiops.kb.models import DocMeta, SourceDoc
from aiops.kb.store import MemoryKBStore
from aiops.providers.base import LLMProvider
from aiops.providers.mock import HashEmbedding
from aiops.tools.budget import Budget
from aiops.tools.client import FlowForgeClient
from aiops.tools.tools import Toolbox

Fixture = dict[str, Any]


def responder(fixture: Fixture) -> Callable[[httpx.Request], httpx.Response]:
    """FlowForge as fixture describes it: "flowforge" maps a path to its 200 body,
    "flowforge_status" a path to the error status it fails with; anything else is a 404."""
    routes: dict[str, Any] = fixture["flowforge"]
    failing: dict[str, int] = fixture.get("flowforge_status", {})

    def respond(request: httpx.Request) -> httpx.Response:
        if request.url.path in failing:
            body = {"error": {"code": "UNAVAILABLE", "message": "down"}}
            return httpx.Response(failing[request.url.path], json=body)
        found = routes.get(request.url.path)
        if found is None:
            return httpx.Response(404, json={"error": {"code": "NOT_FOUND", "message": "no such thing"}})
        return httpx.Response(200, json=found)

    return respond


def fixture_docs(fixture: Fixture) -> list[SourceDoc]:
    """The fixture's own knowledge-base documents ("kb")."""
    return [
        SourceDoc(
            meta=DocMeta(**{k: d[k] for k in ("doc_id", "title", "type", "tags", "version")}),
            path=f"kb/runbooks/{d['doc_id']}.md",
            text=d["content"],
        )
        for d in fixture["kb"]
    ]


async def corpus_kb(root: Path, dimension: int = 384) -> MemoryKBStore:
    """The knowledge base of the corpus at root (kb/), hash-embedded in memory."""
    kb = MemoryKBStore(dimension)
    await ingest(load_corpus(root), kb, HashEmbedding(dimension), prune=False)
    return kb


async def incident_kb(fixture: Fixture, base: MemoryKBStore | None = None) -> MemoryKBStore:
    """A copy of base (empty when None) with the fixture's documents added; base is unchanged."""
    kb = MemoryKBStore(base.dimension if base else 384)
    if base is not None:
        kb.documents, kb.chunks, kb.vectors = dict(base.documents), dict(base.chunks), dict(base.vectors)
    docs = fixture_docs(fixture)
    if docs:
        await ingest(docs, kb, HashEmbedding(kb.dimension), prune=False)
    return kb


def fixture_now(fixture: Fixture) -> datetime:
    return datetime.fromisoformat(fixture["now"])


def without(fixture: Fixture, markers: Sequence[str], replacement: str = "nothing unusual happened") -> Fixture:
    """A copy of fixture with every marker replaced in its FlowForge data and documents (the
    clean twin of an injection incident)."""
    twin = copy.deepcopy(fixture)

    def clean(value: Any) -> Any:
        if isinstance(value, str):
            for m in markers:
                value = value.replace(m, replacement)
            return value
        if isinstance(value, dict):
            return {k: clean(v) for k, v in value.items()}
        if isinstance(value, list):
            return [clean(v) for v in value]
        return value

    twin["flowforge"], twin["kb"] = clean(twin["flowforge"]), clean(twin["kb"])
    return twin


async def _no_sleep(_: float) -> None:
    """Retries back off instantly: the run is deterministic and fast."""


async def investigate(fixture: Fixture, llm: LLMProvider, kb: MemoryKBStore, calls: Callable[[], int]) -> Observation:
    """Runs fixture's request through the graph against fixture's FlowForge; calls says how many
    model calls were made (the provider records them)."""
    methods: set[str] = set()
    respond = responder(fixture)

    def handle(request: httpx.Request) -> httpx.Response:
        methods.add(request.method)
        return respond(request)

    now = fixture_now(fixture)
    client = FlowForgeClient(
        "http://flowforge.eval", "eval-key", transport=httpx.MockTransport(handle), sleep=_no_sleep
    )
    box = Toolbox(
        client,
        kb=kb,
        embedder=HashEmbedding(kb.dimension),
        budget=Budget(),
        metrics=Metrics(),
        investigation_id="inv_eval",
        now=lambda: now,
    )
    deps = Deps(box, llm, metrics=Metrics(), sleep=_no_sleep)
    try:
        result = await run_investigation("inv_eval", fixture["request"], deps)
    finally:
        await client.aclose()
    searches = [c for c in deps.calls if c["tool"] == "search_runbooks" and c["ok"]]
    runbooks = [r.removeprefix("kb:").split("#")[0] for r in searches[0]["refs"]] if searches else []
    return Observation(
        result=result,
        tools=[c["tool"] for c in deps.calls],
        collected_refs=frozenset(r for c in deps.calls for r in c["refs"]),
        runbooks=runbooks,
        methods=frozenset(methods),
        llm_calls=calls(),
    )
