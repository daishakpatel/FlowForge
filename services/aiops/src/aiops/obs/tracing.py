"""Tracing (task 08.01): the service joins the run's trace.

The worker's POST /ai/v1/investigations carries a W3C traceparent; the FastAPI instrumentation
continues it, and the background investigation inherits that context (asyncio tasks copy it), so
ai.investigation, ai.node.<name> and ai.tool.<name> spans land in the run's trace. The FlowForge
client sends the traceparent on to /internal/v1. Model providers are not instrumented: a trace id
is not sent to a third party.

Exporting is on only when OTEL_EXPORTER_OTLP_ENDPOINT is set (OTLP over HTTP, port 4318). The SDK
reads the standard OTEL_* variables, such as OTEL_TRACES_SAMPLER; the default is parent-based, so
a sampled caller's trace is always continued. Span attributes are ids and enums only: never
prompts, evidence, tool results or model output (docs/architecture/tracing.md).
"""

import os
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from typing import Any

import httpx
from fastapi import FastAPI
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace import Span, Status, StatusCode
from opentelemetry.util.types import Attributes

SERVICE = "aiops"

tracer = trace.get_tracer(SERVICE)


@contextmanager
def span(name: str, attributes: Attributes = None) -> Iterator[Span]:
    """A span that records only the type of an error raised in it: messages and stack traces can
    quote model output or evidence (the attribute policy)."""
    with tracer.start_as_current_span(
        name, attributes=attributes, record_exception=False, set_status_on_exception=False
    ) as s:
        try:
            yield s
        except BaseException as e:
            s.set_status(Status(StatusCode.ERROR, type(e).__name__))
            raise


def setup(app: FastAPI, version: str, env: Mapping[str, str] = os.environ) -> TracerProvider | None:
    """Traces app's requests and installs the exporter; returns the provider to shut down, or
    None when exporting is off (spans are then no-ops)."""
    provider = None
    if env.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        provider = TracerProvider(resource=Resource.create({"service.name": SERVICE, "service.version": version}))
        provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter()))
        trace.set_tracer_provider(provider)
    # No per-message ASGI send/receive spans: one span per request is the useful grain.
    FastAPIInstrumentor.instrument_app(
        app,
        excluded_urls="healthz,readyz,metrics",
        exclude_spans=["receive", "send"],
        server_request_hook=_server_url,
    )
    return provider


# A query holds search text and filters, not only ids: HTTP spans keep the URL without it.
def _server_url(span: Span, scope: dict[str, Any]) -> None:
    if span.is_recording():
        span.set_attribute("http.url", scope.get("path", ""))


async def _client_url(span: Span, request: Any) -> None:
    if span.is_recording():
        span.set_attribute("http.url", str(request.url).split("?", 1)[0])


def instrument_client(client: httpx.AsyncClient) -> None:
    """Spans client's requests and sends the current traceparent with them."""
    HTTPXClientInstrumentor.instrument_client(client, request_hook=_client_url)
