"""The service's entry point: uvicorn --factory aiops.api.main:build   (Dockerfile.aiops).

It reads the AI_* environment, logs it redacted, builds the providers (live adapters only in live
mode) and the investigation store. With AI_DB_URL, startup opens the pool and checks the embedding
dimension against kb_chunks (a mismatch stops the service); without it, investigations live in
memory, and so is the knowledge base (development only). Startup then resumes unfinished
investigations (06.05); without AI_FLOWFORGE_TOKEN the service still starts and every
investigation fails with that reason.
"""

import os
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from psycopg_pool import AsyncConnectionPool

from aiops.api.app import create_app
from aiops.api.investigations import InvestigationRunner, deps_factory
from aiops.core.config import Settings
from aiops.core.errors import ConfigError
from aiops.core.logging import configure_logging
from aiops.core.metrics import Metrics
from aiops.db.store import InvestigationStore, MemoryInvestigationStore, PGInvestigationStore, check_embedding_dimension
from aiops.kb.store import KBStore, MemoryKBStore, PGKBStore
from aiops.obs import tracing
from aiops.providers.counted import counted
from aiops.providers.factory import build_providers
from aiops.tools.client import FlowForgeClient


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
    metrics = Metrics()
    llm, embedder = counted(llm, embedder, metrics)
    client: FlowForgeClient | None = None
    try:
        client = FlowForgeClient.from_settings(settings)
    except ConfigError as e:
        log.warning("investigations will fail", extra={"reason": str(e)})
    deps = deps_factory(settings, client=client, llm=llm, kb=kb, embedder=embedder, metrics=metrics)
    runner = InvestigationRunner(store, deps, metrics, mode=settings.mode)
    app = create_app(settings, store=store, metrics=metrics, pool=pool, kb=kb, embedder=embedder, runner=runner)
    app.state.llm, app.state.embedder = llm, embedder
    provider = tracing.setup(app, app.version)

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        if pool is not None:
            await pool.open()
            async with pool.connection() as conn:
                await check_embedding_dimension(conn, embedder.dimension)
        await runner.resume_unfinished()
        try:
            yield
        finally:
            await runner.aclose()
            if client is not None:
                await client.aclose()
            if pool is not None:
                await pool.close()
            if provider is not None:
                provider.shutdown()  # flushes the last spans

    app.router.lifespan_context = lifespan
    return app
