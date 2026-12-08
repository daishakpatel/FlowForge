"""Structured logging and metrics (task 06.01)."""

import io
import json
import logging

from prometheus_client import generate_latest

from aiops.core.logging import configure_logging, request_id_var
from aiops.core.metrics import Metrics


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
