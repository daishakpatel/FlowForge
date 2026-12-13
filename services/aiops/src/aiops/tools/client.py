"""FlowForgeClient (task 06.04): the AI service's only way to read FlowForge, over the internal
read API (/internal/v1, role ai-readonly, 06.02; api/openapi/internal.v1.yaml).

It can only GET, and only /internal/v1 paths: there is no other request method, so no tool built
on it can write (ADR-016). Responses are the API's envelopes, Fact ({data, evidence_ref, source,
fetched_at}) and Facts ({items[{evidence_ref, data}], next_cursor, source, fetched_at}); unknown
fields are ignored. Every failure is a FlowForgeError with a code the tools turn into data.

Retries (00C §10.1; every call here is an idempotent GET): 5xx and connection errors with bounded
exponential backoff and full jitter, 429 after its Retry-After (capped); timeouts are not retried,
the investigation's time budget matters more than one answer.
"""

import asyncio
import random
import re
import ssl
from collections.abc import Awaitable, Callable, Mapping
from datetime import datetime
from types import TracebackType
from typing import Any, Literal

import httpx
from pydantic import BaseModel, ConfigDict, ValidationError

from aiops.core.config import Settings
from aiops.core.errors import AiopsError, ConfigError
from aiops.obs import tracing

ErrorCode = Literal[
    "invalid_argument", "unauthorized", "not_found", "rate_limited", "unavailable", "timeout", "bad_response"
]


class FlowForgeError(AiopsError):
    """A call to the internal read API failed; code says how, status is the HTTP status if any."""

    def __init__(self, message: str, *, code: ErrorCode, status: int | None = None) -> None:
        super().__init__(message)
        self.code: ErrorCode = code
        self.status = status


class _Envelope(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True)


class Fact(_Envelope):
    """One record and the evidence ref that cites it (InternalFact)."""

    data: Any
    evidence_ref: str
    source: str
    fetched_at: datetime


class FactItem(_Envelope):
    evidence_ref: str
    data: Any


class Facts(_Envelope):
    """A list of records, each with its evidence ref (InternalFacts)."""

    items: list[FactItem]
    next_cursor: str | None
    source: str
    fetched_at: datetime


# No "%": tool arguments never need escaping, so an escape here could only hide a ".." or "/".
_PATH = re.compile(r"^/internal/v1/[A-Za-z0-9._~:@!$&'()*+,;=/-]+$")
_BACKOFF_BASE_S = 0.2
_BACKOFF_CAP_S = 2.0


def _code(status: int) -> ErrorCode:
    if status in (401, 403):
        return "unauthorized"
    if status == 404:
        return "not_found"
    if status == 429:
        return "rate_limited"
    if status >= 500:
        return "unavailable"
    return "invalid_argument"


def _message(resp: httpx.Response) -> str:
    try:
        err = resp.json().get("error", {})
        return str(err.get("message", ""))[:300]
    except (ValueError, AttributeError):
        return ""


def _parse(path: str, resp: httpx.Response) -> Fact | Facts:
    try:
        body = resp.json()
        if not isinstance(body, dict):
            raise ValueError("not an object")
        return Facts.model_validate(body) if "items" in body else Fact.model_validate(body)
    except (ValueError, ValidationError) as e:
        raise FlowForgeError(f"GET {path}: unexpected response body", code="bad_response", status=200) from e


class FlowForgeClient:
    """A GET-only client for /internal/v1. Use as an async context manager or call aclose."""

    def __init__(
        self,
        base_url: str,
        token: str,
        *,
        timeout_s: float = 10.0,
        max_attempts: int = 3,
        max_backoff_s: float = 5.0,
        transport: httpx.AsyncBaseTransport | None = None,
        verify: ssl.SSLContext | bool = True,
        sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: random.Random | None = None,
    ) -> None:
        self._http = httpx.AsyncClient(
            base_url=base_url,
            headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
            timeout=timeout_s,
            transport=transport,
            verify=verify,
            follow_redirects=False,
        )
        tracing.instrument_client(self._http)  # FlowForge's /internal/v1 continues the run's trace (08.01)
        self._max_attempts = max(1, max_attempts)
        self._max_backoff_s = max_backoff_s
        self._sleep = sleep
        self._rng = rng or random.Random()  # noqa: S311 - backoff jitter, not security

    @classmethod
    def from_settings(cls, s: Settings, **kw: Any) -> "FlowForgeClient":
        """A client for AI_FLOWFORGE_URL with the ai-readonly key AI_FLOWFORGE_TOKEN."""
        if s.flowforge_token is None:
            raise ConfigError("AI_FLOWFORGE_TOKEN is not set: the tools need an ai-readonly key")
        if s.flowforge_ca is not None:  # FlowForge over TLS with a private CA (09.01)
            kw.setdefault("verify", ssl.create_default_context(cafile=str(s.flowforge_ca)))
        return cls(s.flowforge_url, s.flowforge_token.get_secret_value(), **kw)

    async def get(
        self, path: str, params: Mapping[str, str | int] | None = None, *, investigation_id: str | None = None
    ) -> Fact | Facts:
        """GETs path, an /internal/v1 path, and returns its envelope. investigation_id is sent as
        X-FlowForge-Investigation-ID, which FlowForge audits (06.02)."""
        if not _PATH.match(path) or ".." in path.split("/"):
            raise FlowForgeError(f"not an internal read path: {path[:100]!r}", code="invalid_argument")
        headers = {"X-FlowForge-Investigation-ID": investigation_id} if investigation_id else {}
        last = FlowForgeError(f"GET {path}: no attempt was made", code="unavailable")
        for attempt in range(1, self._max_attempts + 1):
            delay = self._backoff(attempt)
            try:
                resp = await self._http.get(path, params=dict(params or {}), headers=headers)
            except httpx.TimeoutException as e:
                raise FlowForgeError(f"GET {path}: timed out", code="timeout") from e
            except httpx.TransportError as e:
                last = FlowForgeError(f"GET {path}: FlowForge is unreachable ({type(e).__name__})", code="unavailable")
            else:
                if resp.status_code == 200:
                    return _parse(path, resp)
                status = resp.status_code
                last = FlowForgeError(
                    f"GET {path}: {status} {_message(resp)}".rstrip(), code=_code(status), status=status
                )
                if status == 429:
                    delay = self._retry_after(resp, delay)
                elif status < 500:
                    raise last
            if attempt < self._max_attempts:
                await self._sleep(delay)
        raise last

    def _backoff(self, attempt: int) -> float:
        return self._rng.uniform(0, min(_BACKOFF_CAP_S, self._max_backoff_s, _BACKOFF_BASE_S * 2 ** (attempt - 1)))

    def _retry_after(self, resp: httpx.Response, default: float) -> float:
        try:
            after = float(resp.headers.get("Retry-After", ""))
        except ValueError:
            return default
        return min(max(after, 0.0), self._max_backoff_s)

    async def aclose(self) -> None:
        await self._http.aclose()

    async def __aenter__(self) -> "FlowForgeClient":
        return self

    async def __aexit__(
        self, et: type[BaseException] | None, e: BaseException | None, tb: TracebackType | None
    ) -> None:
        await self.aclose()
