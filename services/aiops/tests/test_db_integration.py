"""The aiops database (task 06.01 §8) on a pgvector container: migrations up and down, the
dimension check and the investigation store (with its run lifecycle, 06.05). Needs Docker: make
ai-test-integration."""

import os
from collections.abc import AsyncIterator, Iterator
from datetime import UTC, datetime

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


async def test_an_investigation_runs_once_and_its_steps_and_result_are_stored(pool: AsyncConnectionPool) -> None:
    store = PGInvestigationStore(pool)
    await store.create("inv_run_1", {"question": "why?"})
    assert "inv_run_1" in [r.id for r in await store.unfinished(10)]
    assert await store.begin("inv_run_1")
    at = datetime.now(UTC)
    await store.add_step("inv_run_1", 0, "parse_request", {"inputs_hash": "a"}, at, at)
    await store.add_step("inv_run_1", 1, "fetch_run_context", {"inputs_hash": "b"}, at, at)
    await store.add_step("inv_run_1", 1, "fetch_run_context", {"inputs_hash": "c"}, at, at)  # replaced

    assert await store.begin("inv_run_1")  # a restart after a crash forgets the steps
    await store.add_step("inv_run_1", 0, "parse_request", {"inputs_hash": "d"}, at, at)
    await store.finish("inv_run_1", "completed", {"status": "completed"}, [{"ref_id": "run:x"}])

    got = await store.get("inv_run_1")
    assert got is not None
    assert got.status == "completed"
    assert got.result == {"status": "completed"}
    assert got.completed_at is not None
    assert not await store.begin("inv_run_1")  # finished: never runs again
    assert "inv_run_1" not in [r.id for r in await store.unfinished(10)]
    async with pool.connection() as conn:
        cur = await conn.execute(
            "SELECT step_idx, detail FROM investigation_steps WHERE investigation_id = 'inv_run_1' ORDER BY step_idx"
        )
        assert await cur.fetchall() == [(0, {"inputs_hash": "d"})]
        cur = await conn.execute("SELECT evidence FROM investigations WHERE id = 'inv_run_1'")
        assert await cur.fetchone() == ([{"ref_id": "run:x"}],)
    with pytest.raises(ValueError, match="finished"):
        await store.finish("inv_run_1", "running", {}, [])
