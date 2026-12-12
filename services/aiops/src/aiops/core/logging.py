"""Structured JSON logging (task 06.01): one JSON object per line, with the current request id.

The request id comes from request_id_var, which the API's middleware sets for each request. Fields
passed with extra= are added to the record. Never log secrets, prompts, payloads or results (00C
§10.2): log ids and counts.
"""

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import IO, Any

from opentelemetry import trace

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)

# Attributes every LogRecord has; anything else came from extra= and is logged as a field.
_STANDARD = set(vars(logging.makeLogRecord({}))) | {"message", "asctime"}


class JSONFormatter(logging.Formatter):
    """Formats a record as one JSON line: ts, level, msg, service, request_id and its extras."""

    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname.lower(),
            "msg": record.getMessage(),
            "service": "aiops",
            "logger": record.name,
            "request_id": request_id_var.get(),
        }
        ctx = trace.get_current_span().get_span_context()
        if ctx.is_valid:  # 08.03: the line joins the run's trace (00E §11 log fields)
            out["trace_id"], out["span_id"] = format(ctx.trace_id, "032x"), format(ctx.span_id, "016x")
        out.update({k: v for k, v in vars(record).items() if k not in _STANDARD})
        if record.exc_info:
            out["exc"] = self.formatException(record.exc_info)
        return json.dumps(out, default=str)


def configure_logging(level: str, stream: IO[str] | None = None) -> logging.Logger:
    """Sets up the "aiops" logger (and returns it): JSON lines to stream (stderr) at level."""
    handler = logging.StreamHandler(stream or sys.stderr)
    handler.setFormatter(JSONFormatter())
    logger = logging.getLogger("aiops")
    logger.handlers[:] = [handler]
    logger.setLevel(level.upper())
    logger.propagate = False
    # uvicorn's own lines in the same JSON (08.03: every line is JSON). Its access line is off: it
    # carries the raw path and query; the middleware's "http request" line replaces it.
    for name in ("uvicorn", "uvicorn.error"):
        uv = logging.getLogger(name)
        uv.handlers[:] = [handler]
        uv.setLevel(level.upper())
        uv.propagate = False
    # Any other library's warnings (e.g. the OTLP exporter retrying) too, instead of Python's
    # plain-text fallback; the root keeps its WARNING level. Replaces this function's own earlier one.
    root = logging.getLogger()
    root.handlers[:] = [h for h in root.handlers if not isinstance(h.formatter, JSONFormatter)] + [handler]
    access = logging.getLogger("uvicorn.access")
    access.handlers.clear()
    access.propagate = False
    access.disabled = True
    return logger
