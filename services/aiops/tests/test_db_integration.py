"""The aiops database (task 06.01 §8) on a pgvector container: migrations up and down, the
dimension check and the investigation store. Needs Docker: make ai-test-integration."""

import os
from collections.abc import AsyncIterator, Iterator

import psycopg
import pytest
from alembic import command
from alembic.config import Config
from psycopg_pool import AsyncConnectionPool
from testcontainers.community.postgres import PostgresContainer

from aiops.core.errors import DimensionMismatchError
from aiops.db.store import PGInvestigationStore, check_embedding_dimension

pytestmark = [pytest.mark.integration, pytest.mark.enable_socket]

PG_IMAGE = "pgvector/pgvector:0.8.7-pg16"  # as internal/testutil.PGImage and Compose
SERVICE_DIR = os.path.dirname(os.path.dirname(__file__))
TABLES = {"kb_documents", "kb_chunks", "kb_ingest_runs", "investigations", "investigation_steps", "eval_runs"}


@pytest.fixture(scope="module")
def dsn() -> Iterator[str]:
    with PostgresContainer(PG_IMAGE, driver=None) as pg:
        url = pg.get_connection_url()
        with psycopg.connect(url, autocommit=True) as conn:
            conn.execute("CREATE EXTENSION IF NOT EXISTS vector")  # the Compose init script's job
        yield url


def _alembic(dsn: str) -> Config:
    cfg = Config(os.path.join(SERVICE_DIR, "alembic.ini"))
    cfg.set_main_option("script_location", os.path.join(SERVICE_DIR, "migrations"))
    cfg.attributes["db_url"] = dsn
    return cfg


def _tables(dsn: str) -> set[str]:
    with psycopg.connect(dsn) as conn:
        rows = conn.execute("SELECT tablename FROM pg_tables WHERE schemaname = 'public'").fetchall()
    return {r[0] for r in rows} & TABLES


def test_migrations_apply_and_roll_back(dsn: str) -> None:
    command.upgrade(_alembic(dsn), "head")
    assert _tables(dsn) == TABLES
    with psycopg.connect(dsn) as conn:
        hnsw = conn.execute(
            "SELECT indexdef FROM pg_indexes WHERE tablename = 'kb_chunks' AND indexdef LIKE '%hnsw%'"
        ).fetchall()
    assert hnsw, "kb_chunks has no HNSW index"
    command.downgrade(_alembic(dsn), "base")
    assert _tables(dsn) == set()
    command.upgrade(_alembic(dsn), "head")  # again, from empty: the other tests use it
    assert _tables(dsn) == TABLES


@pytest.fixture
async def pool(dsn: str) -> AsyncIterator[AsyncConnectionPool]:
    command.upgrade(_alembic(dsn), "head")
    async with AsyncConnectionPool(dsn, min_size=1, max_size=2, open=False) as p:
        yield p


async def test_dimension_check_fails_fast_on_a_mismatch(pool: AsyncConnectionPool) -> None:
    async with pool.connection() as conn:
        await check_embedding_dimension(conn, 384)
        with pytest.raises(DimensionMismatchError, match="384"):
            await check_embedding_dimension(conn, 512)


async def test_investigation_store_is_idempotent_by_id(pool: AsyncConnectionPool) -> None:
    store = PGInvestigationStore(pool)
    rec, created = await store.create("inv_test_1", {"question": "why?"})
    assert created
    assert rec.status == "pending"
    again, created = await store.create("inv_test_1", {"question": "a different body"})
    assert not created
    assert again.request == {"question": "why?"}
    got = await store.get("inv_test_1")
    assert got is not None
    assert got.id == "inv_test_1"
    assert await store.get("inv_missing") is None
    await store.create("inv_test_2", {"question": "and?"})
    page = await store.list(limit=1)
    assert [r.id for r in page] == ["inv_test_2"]
