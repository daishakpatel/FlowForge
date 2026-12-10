"""The service's entry point: uvicorn --factory aiops.api.main:build   (Dockerfile.aiops).

It reads the AI_* environment, logs it redacted, builds the providers (live adapters only in live
mode) and the investigation store. With AI_DB_URL, startup opens the pool and checks the embedding
dimension against kb_chunks (a mismatch stops the service); without it, investigations live in
memory, and so is the knowledge base (development only).
"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from psycopg_pool import AsyncConnectionPool

from aiops.api.app import create_app
from aiops.core.config import Settings
from aiops.core.logging import configure_logging
from aiops.db.store import InvestigationStore, MemoryInvestigationStore, PGInvestigationStore, check_embedding_dimension
from aiops.kb.store import KBStore, MemoryKBStore, PGKBStore
from aiops.providers.factory import build_providers


def build() -> FastAPI:
    settings = Settings.load(os.environ)
    log = configure_logging(settings.log_level)
    log.info("starting", extra={"config": settings.redacted()})
    llm, embedder = build_providers(settings)
    pool: AsyncConnectionPool | None = None
    store: InvestigationStore = MemoryInvestigationStore()
    kb: KBStore = MemoryKBStore(embedder.dimension)
    if settings.db_url is not None:
        pool = AsyncConnectionPool(settings.db_url.get_secret_value(), min_size=1, max_size=5, open=False)
        store, kb = PGInvestigationStore(pool), PGKBStore(pool)
    else:
        log.warning("AI_DB_URL is unset: investigations and the knowledge base are kept in memory (development only)")
    app = create_app(settings, store=store, pool=pool, kb=kb, embedder=embedder)
    app.state.llm, app.state.embedder = llm, embedder

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if pool is not None:
            await pool.open()
            async with pool.connection() as conn:
                await check_embedding_dimension(conn, embedder.dimension)
        try:
            yield
        finally:
            if pool is not None:
                await pool.close()

    app.router.lifespan_context = lifespan
    return app
