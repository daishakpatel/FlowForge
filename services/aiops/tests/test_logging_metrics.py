"""Structured logging and metrics (task 06.01)."""

import asyncio
import contextlib
import io
import json
import logging
from collections.abc import Sequence
from typing import Any

import pytest
from prometheus_client import generate_latest

from aiops.core.errors import ProviderError
from aiops.core.logging import JSONFormatter, configure_logging, request_id_var
from aiops.core.metrics import Metrics
from aiops.providers.base import LLMResponse
from aiops.providers.counted import counted


def test_logs_are_json_lines_with_the_request_id() -> None:
    out = io.StringIO()
    logger = configure_logging("info", stream=out)
    token = request_id_var.set("req_123")
    try:
        logger.info("investigation accepted", extra={"investigation_id": "inv_1"})
    finally:
        request_id_var.reset(token)
    logger.debug("hidden at info")
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    assert len(lines) == 1
    rec = lines[0]
    assert rec["msg"] == "investigation accepted"
    assert rec["level"] == "info"
    assert rec["service"] == "aiops"
    assert rec["request_id"] == "req_123"
    assert rec["investigation_id"] == "inv_1"
    assert "ts" in rec


def test_logs_without_a_request_carry_none() -> None:
    out = io.StringIO()
    configure_logging("info", stream=out).warning("startup")
    assert json.loads(out.getvalue())["request_id"] is None
    logging.getLogger("aiops").handlers.clear()


def test_uvicorn_lines_are_json_and_its_access_log_is_off() -> None:
    """08.03: every line the process writes is JSON. uvicorn's own lines go through the same
    formatter; its access line (raw path and query) is replaced by the service's own request line."""
    out = io.StringIO()
    configure_logging("info", stream=out)
    logging.getLogger("uvicorn.error").info("Started server process [%d]", 42)
    access = logging.getLogger("uvicorn.access")
    access.info('%s - "%s %s HTTP/%s" %d', "127.0.0.1:1", "GET", "/x?password=p", "1.1", 200)
    lines = [json.loads(line) for line in out.getvalue().splitlines()]
    assert [r["msg"] for r in lines] == ["Started server process [42]"]
    assert lines[0]["service"] == "aiops"
    assert lines[0]["logger"] == "uvicorn.error"
    logging.getLogger("aiops").handlers.clear()


def test_library_warnings_are_json_too() -> None:
    """08.03: a library's warning (the OTLP exporter's retries) is a JSON line, not Python's
    plain-text fallback."""
    out = io.StringIO()
    configure_logging("info", stream=out)
    logging.getLogger("opentelemetry.exporter.otlp.proto.http").warning("Transient error %s, retrying", "reset")
    logging.getLogger("some.library").info("below the root's WARNING: dropped")
    (rec,) = [json.loads(line) for line in out.getvalue().splitlines()]
    assert rec["msg"] == "Transient error reset, retrying"
    assert rec["logger"] == "opentelemetry.exporter.otlp.proto.http"
    configure_logging("info", stream=io.StringIO())  # again: still one JSON handler on the root
    assert sum(isinstance(h.formatter, JSONFormatter) for h in logging.getLogger().handlers) == 1
    logging.getLogger("aiops").handlers.clear()


def test_metric_names_follow_the_convention() -> None:
    m = Metrics()
    m.http_requests.labels(method="GET", route="/healthz", status="200").inc()
    m.http_duration.labels(route="/healthz").observe(0.01)
    m.provider_calls.labels(provider="mock", outcome="ok").inc()
    text = generate_latest(m.registry).decode()
    for name in (
        "flowforge_ai_http_requests_total",
        "flowforge_ai_http_request_duration_seconds_bucket",
        "flowforge_ai_provider_calls_total",
    ):
        assert name in text


class _Flaky:
    """A provider that fails retryably, then permanently, then succeeds."""

    name = "scripted"
    dimension = 4

    def __init__(self) -> None:
        self.errors = [
            ProviderError("busy", provider="scripted", retryable=True),
            ProviderError("bad", provider="scripted", retryable=False),
        ]

    async def complete(self, messages: Sequence[Any], tools: Any = None, schema: Any = None) -> LLMResponse:
        if self.errors:
            raise self.errors.pop(0)
        return LLMResponse(text="ok")

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [[0.0] * 4 for _ in texts]


async def test_provider_calls_are_counted_by_provider_and_outcome() -> None:
    m = Metrics()
    llm, emb = counted(_Flaky(), _Flaky(), m)
    for _ in range(3):
        with contextlib.suppress(ProviderError):
            await llm.complete([])
    await emb.embed(["a"])
    for outcome, want in [("retryable", 1), ("permanent", 1), ("ok", 2)]:
        got = m.registry.get_sample_value(
            "flowforge_ai_provider_calls_total", {"provider": "scripted", "outcome": outcome}
        )
        assert got == want, outcome
    assert llm.name == "scripted"
    assert emb.dimension == 4


class _Raising:
    name = "scripted"
    dimension = 4

    def __init__(self, error: BaseException) -> None:
        self.error = error

    async def complete(self, messages: Sequence[Any], tools: Any = None, schema: Any = None) -> LLMResponse:
        raise self.error

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        raise self.error


@pytest.mark.parametrize("error", [asyncio.CancelledError(), RuntimeError("sdk bug")])
async def test_unclassified_provider_failures_are_counted_permanent(error: BaseException) -> None:
    m = Metrics()
    llm, emb = counted(_Raising(error), _Raising(error), m)
    with pytest.raises(type(error)):
        await llm.complete([])
    with pytest.raises(type(error)):
        await emb.embed(["a"])
    got = m.registry.get_sample_value(
        "flowforge_ai_provider_calls_total", {"provider": "scripted", "outcome": "permanent"}
    )
    assert got == 2


def test_no_created_series() -> None:
    m = Metrics()
    m.investigations.labels(outcome="completed").inc()
    assert b"_created" not in generate_latest(m.registry)
