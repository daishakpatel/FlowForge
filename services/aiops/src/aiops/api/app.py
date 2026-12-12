"""The FastAPI app (00E §10, task 06.01).

/ai/v1/* needs the service key (FF_AI_SERVICE_KEY) as a bearer token; without a configured key
every such request is refused (fail closed). /healthz, /readyz, /metrics and /openapi.json are
open. Errors use 00E §4's envelope and always carry the request id (X-Request-ID, echoed).
"""

import asyncio
import hmac
import logging
import time
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Annotated, Any

from fastapi import APIRouter, Depends, FastAPI, Header, Query, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from psycopg_pool import AsyncConnectionPool
from pydantic import ValidationError
from starlette.exceptions import HTTPException as StarletteHTTPException

from aiops.api.investigations import InvestigationRunner
from aiops.api.schemas import (
    ErrorEnvelope,
    InvestigationAccepted,
    InvestigationList,
    InvestigationRequest,
    InvestigationView,
    KnowledgeIngestRequest,
    KnowledgeSearchResult,
    ReindexResult,
)
from aiops.core.config import Settings
from aiops.core.errors import DimensionMismatchError, InvalidDocumentError, ProviderError
from aiops.core.ids import new_id
from aiops.core.logging import request_id_var
from aiops.core.metrics import Metrics
from aiops.db.store import MAX_LIST, InvestigationRecord, InvestigationStore
from aiops.kb.ingest import ingest, load_corpus, load_paths, reindex
from aiops.kb.models import DocId, DocMeta, DocType, IngestRun, KBFilter, SourceDoc
from aiops.kb.retriever import MAX_K, PgVectorRetriever
from aiops.kb.store import KBStore, MemoryKBStore
from aiops.providers.base import EmbeddingProvider
from aiops.providers.mock import HashEmbedding

_CODES = {
    400: "INVALID_ARGUMENT",
    401: "UNAUTHENTICATED",
    403: "PERMISSION_DENIED",
    404: "NOT_FOUND",
    405: "INVALID_ARGUMENT",
    409: "CONFLICT",
    501: "NOT_IMPLEMENTED",
    503: "UNAVAILABLE",
}
_ERRORS: dict[int | str, dict[str, Any]] = {
    status: {"model": ErrorEnvelope, "description": code}
    for status, code in _CODES.items()
    if status in (400, 401, 404, 503)
}
# The method label's closed set: the client chooses the method, so anything else is "other".
_METHODS = frozenset({"GET", "POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS"})
_log = logging.getLogger("aiops.api")


def _envelope(status: int, message: str, details: list[dict[str, Any]] | None = None) -> JSONResponse:
    body = {
        "error": {
            "code": _CODES.get(status, "INTERNAL"),
            "message": message,
            "details": details or [],
            "request_id": request_id_var.get() or "",
        }
    }
    return JSONResponse(body, status_code=status)


def _view(r: InvestigationRecord) -> InvestigationView:
    return InvestigationView.model_validate(
        {
            "investigation_id": r.id,
            "status": r.status,
            "request": r.request,
            "result": r.result,
            "created_at": r.created_at,
            "completed_at": r.completed_at,
        }
    )


def create_app(
    settings: Settings,
    *,
    store: InvestigationStore,
    metrics: Metrics | None = None,
    pool: AsyncConnectionPool | None = None,
    kb: KBStore | None = None,
    embedder: EmbeddingProvider | None = None,
    runner: InvestigationRunner | None = None,
) -> FastAPI:
    """The app over store and the knowledge base kb (in memory when None), embedding with
    embedder (HashEmbedding when None). pool, when given, is what /readyz pings. runner runs
    accepted investigations; without one they stay pending."""
    m = metrics or Metrics()
    kb_store: KBStore = kb or MemoryKBStore(settings.embed_dim)
    embed: EmbeddingProvider = embedder or HashEmbedding(settings.embed_dim)
    kb_writes = asyncio.Lock()  # one ingest or reindex at a time per process
    app = FastAPI(title="FlowForge AI operations service", version="v1", docs_url=None, redoc_url=None)

    @app.middleware("http")
    async def _observe(request: Request, call_next: Callable[[Request], Awaitable[Response]]) -> Response:
        rid = request.headers.get("X-Request-ID") or new_id("req")
        token = request_id_var.set(rid[:64])
        start = time.perf_counter()
        try:
            try:
                response = await call_next(request)
            except Exception:  # noqa: BLE001 - the boundary: anything unhandled becomes a 500 envelope
                # E.g. the database is down: log it once here, answer the 00E §4 envelope.
                _log.exception("unhandled error")
                response = _envelope(500, "internal error")
            route = getattr(request.scope.get("route"), "path", "unmatched")
            method = request.method if request.method in _METHODS else "other"
            elapsed = time.perf_counter() - start
            m.http_requests.labels(method=method, route=route, status=str(response.status_code)).inc()
            m.http_duration.labels(route=route).observe(elapsed)
            # 08.03: one JSON line per request, like the Go API's: the route pattern, never the
            # raw path or query (they may carry ids or secrets).
            fields = {"method": method, "route": route, "status": response.status_code}
            _log.info("http request", extra=fields | {"duration_ms": round(elapsed * 1000, 1)})
        finally:
            request_id_var.reset(token)
        response.headers["X-Request-ID"] = rid[:64]
        return response

    @app.exception_handler(StarletteHTTPException)
    async def _http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        return _envelope(exc.status_code, str(exc.detail))

    @app.exception_handler(InvalidDocumentError)
    async def _invalid_document(_: Request, exc: InvalidDocumentError) -> JSONResponse:
        return _envelope(400, str(exc))

    @app.exception_handler(ProviderError)
    async def _provider_down(_: Request, exc: ProviderError) -> JSONResponse:
        _log.warning("embedding provider failed", extra={"error": str(exc)})  # the detail stays in the log
        return _envelope(503, "the embedding provider is unavailable")

    @app.exception_handler(DimensionMismatchError)
    async def _dimension(_: Request, exc: DimensionMismatchError) -> JSONResponse:
        return _envelope(503, str(exc))

    @app.exception_handler(RequestValidationError)
    async def _invalid(_: Request, exc: RequestValidationError) -> JSONResponse:
        details = [{"message": e["msg"], "field": ".".join(str(p) for p in e["loc"][1:])} for e in exc.errors()]
        return _envelope(400, "invalid request", details)

    def require_key(authorization: Annotated[str | None, Header()] = None) -> None:
        expected = settings.service_key.get_secret_value() if settings.service_key else ""
        given = authorization.removeprefix("Bearer ") if authorization and authorization.startswith("Bearer ") else ""
        if not expected or not given or not hmac.compare_digest(given.encode(), expected.encode()):
            raise StarletteHTTPException(401, "a valid service key is required")

    @app.get("/healthz", tags=["ops"])
    async def healthz() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/readyz", tags=["ops"], responses={503: {"model": ErrorEnvelope}})
    async def readyz() -> Any:
        if pool is not None:
            try:
                async with pool.connection(timeout=2) as conn:
                    await conn.execute("SELECT 1")
            except Exception:  # noqa: BLE001 - any failure means not ready
                return _envelope(503, "the aiops database is unreachable")
        return {"status": "ready"}

    @app.get("/metrics", tags=["ops"], response_class=Response)
    async def metrics_endpoint() -> Response:
        return Response(generate_latest(m.registry), media_type=CONTENT_TYPE_LATEST)

    v1 = APIRouter(prefix="/ai/v1", dependencies=[Depends(require_key)], responses=_ERRORS)

    @v1.post("/investigations", status_code=202, response_model=InvestigationAccepted, tags=["investigations"])
    async def start_investigation(req: InvestigationRequest) -> InvestigationAccepted:
        """Stores the investigation (idempotent by investigation_id) and starts it in the background;
        poll GET /ai/v1/investigations/{id} for its result. The same investigation_id returns the
        stored investigation and never runs it again once it has a result."""
        inv_id = req.investigation_id or new_id("inv")
        rec, _ = await store.create(inv_id, req.model_dump(mode="json", by_alias=True, exclude={"investigation_id"}))
        if runner is not None and rec.status == "pending":  # a running one is resumed at startup, not twice
            runner.submit(rec)
        return InvestigationAccepted(investigation_id=rec.id, status=rec.status)

    @v1.get("/investigations", response_model=InvestigationList, tags=["investigations"])
    async def list_investigations(limit: Annotated[int, Query(ge=1, le=MAX_LIST)] = 50) -> InvestigationList:
        return InvestigationList(items=[_view(r) for r in await store.list(limit)])

    @v1.get("/investigations/{investigation_id}", response_model=InvestigationView, tags=["investigations"])
    async def get_investigation(investigation_id: str) -> InvestigationView:
        rec = await store.get(investigation_id)
        if rec is None:
            raise StarletteHTTPException(404, f"investigation {investigation_id} not found")
        return _view(rec)

    def corpus() -> Path:
        if settings.kb_path is None:
            raise StarletteHTTPException(503, "no knowledge-base corpus is configured (AI_KB_PATH)")
        return settings.kb_path

    @v1.post("/knowledge/ingest", response_model=IngestRun, tags=["knowledge"])
    async def ingest_knowledge(req: KnowledgeIngestRequest) -> IngestRun:
        """Ingests knowledge-base documents idempotently: unchanged chunks are not re-embedded.
        paths (files or directories relative to AI_KB_PATH) and inline documents are upserted;
        with neither, the whole corpus at AI_KB_PATH is synced and documents gone from it are
        deleted. The run's counts are returned and logged in kb_ingest_runs."""
        full = not req.paths and not req.documents
        docs: list[SourceDoc] = []
        if full:
            docs = await asyncio.to_thread(load_corpus, corpus())
        elif req.paths:
            docs = await asyncio.to_thread(load_paths, corpus(), req.paths)
        docs += [
            SourceDoc(
                meta=DocMeta.model_validate(d.model_dump(exclude={"content"})),
                path=f"inline:{d.doc_id}",
                text=d.content,
            )
            for d in req.documents
        ]
        async with kb_writes:
            return await ingest(docs, kb_store, embed, prune=full, source="api")

    @v1.get("/knowledge/search", response_model=KnowledgeSearchResult, tags=["knowledge"])
    async def search_knowledge(
        q: Annotated[str, Query(min_length=1, max_length=1000)],
        tags: Annotated[str, Query(max_length=1000, description="comma-separated; a hit's document has them all")] = "",
        type_: Annotated[DocType | None, Query(alias="type")] = None,
        doc_id: Annotated[DocId | None, Query()] = None,
        limit: Annotated[int, Query(ge=1, le=MAX_K)] = 5,
    ) -> KnowledgeSearchResult:
        """The best chunks for q, each with its citation fields (doc_id, section, path,
        chunk_index, score). Hybrid retrieval: embedding similarity fused with full-text rank."""
        try:
            flt = KBFilter(type=type_, tags=[t for t in tags.split(",") if t], doc_id=doc_id)
        except ValidationError as e:
            raise StarletteHTTPException(400, f"invalid filter: {e.errors()[0]['msg']}") from None
        retriever = PgVectorRetriever(store=kb_store, embedder=embed, k=limit, filter=flt, metrics=m)
        return KnowledgeSearchResult(items=await retriever.hits(q))

    @v1.post("/knowledge/reindex", response_model=ReindexResult, tags=["knowledge"])
    async def reindex_knowledge() -> ReindexResult:
        """Re-embeds every stored chunk with the configured provider, e.g. after a model change
        (a new dimension also needs a migration; docs/architecture/ai-kb.md)."""
        async with kb_writes:
            return ReindexResult(chunks=await reindex(kb_store, embed))

    app.include_router(v1)
    return app
