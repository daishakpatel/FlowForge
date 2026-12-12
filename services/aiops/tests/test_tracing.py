"""The AI service joins the caller's trace (task 08.01, §4 and §8): an investigation's
ai.investigation, ai.node.* and ai.tool.* spans share the worker's trace id, FlowForge's
/internal/v1 is called with it, and span attributes stay ids and enums."""

import contextlib
from typing import Any

import httpx
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

from aiops.api.app import create_app
from aiops.api.investigations import InvestigationRunner
from aiops.core.config import Settings
from aiops.core.metrics import Metrics
from aiops.db.store import MemoryInvestigationStore
from aiops.obs import tracing
from conftest import incident, load_incident

KEY = "test-service-key"
TRACE = "0af7651916cd43dd8448eb211c80319c"
PARENT = f"00-{TRACE}-b7ad6b7169203331-01"  # the worker's worker.execute span

EXPORTER = InMemorySpanExporter()
_provider = TracerProvider()
_provider.add_span_processor(SimpleSpanProcessor(EXPORTER))
trace.set_tracer_provider(_provider)  # once per process; other tests' spans are harmless

AI_ATTRIBUTES = {"ai.node", "ai.tool.outcome", "ai.investigation_id"}


async def _investigate(name: str, investigation_id: str) -> tuple[Any, list[Any]]:
    EXPORTER.clear()
    inc = await incident(load_incident(name))
    store, metrics = MemoryInvestigationStore(), Metrics()
    runner = InvestigationRunner(store, lambda _id: inc.deps, metrics)
    app = create_app(Settings.load({"FF_AI_SERVICE_KEY": KEY}), store=store, metrics=metrics, runner=runner)
    assert tracing.setup(app, "test", env={}) is None  # no endpoint: nothing exported, spans still made
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiops.test") as http:
        body = {"investigation_id": investigation_id, "requested_by": "flowforge"} | inc.fixture["request"]
        headers = {"Authorization": f"Bearer {KEY}", "traceparent": PARENT}
        assert (await http.post("/ai/v1/investigations", json=body, headers=headers)).status_code == 202
        await runner.wait()
    return inc, list(EXPORTER.get_finished_spans())


async def test_an_investigation_continues_the_callers_trace() -> None:
    inc, spans = await _investigate("worker-lost", "inv_trace1")
    names = {s.name for s in spans}
    assert "ai.investigation" in names
    assert "ai.node.parse_request" in names
    assert any(n.startswith("ai.tool.") for n in names)
    assert {format(s.context.trace_id, "032x") for s in spans} == {TRACE}
    seen = [r.headers.get("traceparent", "") for r in inc.ff.requests]
    assert seen
    assert all(tp.split("-")[1] == TRACE for tp in seen), "FlowForge must get the run's trace"


async def test_span_attributes_are_ids_and_enums_only() -> None:
    _, spans = await _investigate("worker-lost", "inv_trace2")
    secrets = {KEY, "ff_key_secret"}
    for s in spans:
        attrs = dict(s.attributes or {})
        if s.name.startswith("ai."):
            assert set(attrs) <= AI_ATTRIBUTES, f"{s.name}: {sorted(attrs)}"
        for k, v in attrs.items():
            text = str(v)
            assert len(text) <= 200, f"{s.name}.{k} is {len(text)} characters"
            assert not any(x in text for x in secrets), f"{s.name}.{k} carries a key"
            assert not any(word in k for word in ("prompt", "body", "content")), f"{s.name}.{k}"
            assert "?" not in text, f"{s.name}.{k} keeps a query string: {text}"


async def test_request_spans_drop_the_query_string() -> None:
    EXPORTER.clear()
    app = create_app(Settings.load({"FF_AI_SERVICE_KEY": KEY}), store=MemoryInvestigationStore(), metrics=Metrics())
    tracing.setup(app, "test", env={})
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiops.test") as http:
        await http.get("/ai/v1/investigations?status=private-filter", headers={"Authorization": f"Bearer {KEY}"})
    spans = [s for s in EXPORTER.get_finished_spans() if "http.url" in (s.attributes or {})]
    assert spans, "the request made no HTTP span"
    for s in spans:
        assert "private-filter" not in str(dict(s.attributes or {})), f"{s.name}: {dict(s.attributes or {})}"


def test_a_failed_span_keeps_the_error_type_only() -> None:
    EXPORTER.clear()
    with contextlib.suppress(ValueError), tracing.span("ai.node.x"):
        raise ValueError("model output: " + "secret " * 100)
    (s,) = EXPORTER.get_finished_spans()
    assert not s.events, "a stack trace and message were recorded"
    assert s.status.description == "ValueError"
