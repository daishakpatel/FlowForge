"""Investigation persistence (task 06.01): investigations are stored from the moment they are
requested, so request handlers keep no state (06.05 runs them).

InvestigationStore is the seam; PGInvestigationStore is the aiops database's, MemoryInvestigationStore
serves tests and a service started without AI_DB_URL (dev only: nothing survives a restart).
"""

from datetime import UTC, datetime
from typing import Any, Literal, Protocol

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel

from aiops.core.errors import DimensionMismatchError

InvestigationStatus = Literal["pending", "running", "completed", "insufficient_evidence", "failed"]

# Bounds every list read (00C §9: every SELECT has a LIMIT).
MAX_LIST = 200


class InvestigationRecord(BaseModel):
    """An investigations row."""

    id: str
    request: dict[str, Any]
    status: InvestigationStatus
    result: dict[str, Any] | None = None
    created_at: datetime
    completed_at: datetime | None = None


class InvestigationStore(Protocol):
    """Stores investigations, idempotent by id."""

    async def create(self, id: str, request: dict[str, Any]) -> tuple[InvestigationRecord, bool]:
        """Stores a pending investigation, or returns the existing one with that id unchanged.
        The bool is whether it was created."""
        ...

    async def get(self, id: str) -> InvestigationRecord | None: ...

    async def list(self, limit: int) -> list[InvestigationRecord]:
        """The newest investigations, at most min(limit, MAX_LIST)."""
        ...


class MemoryInvestigationStore:
    """InvestigationStore in memory (tests; a service without AI_DB_URL)."""

    def __init__(self) -> None:
        self._rows: dict[str, InvestigationRecord] = {}

    async def create(self, id: str, request: dict[str, Any]) -> tuple[InvestigationRecord, bool]:
        if id in self._rows:
            return self._rows[id], False
        rec = InvestigationRecord(id=id, request=request, status="pending", created_at=datetime.now(UTC))
        self._rows[id] = rec
        return rec, True

    async def get(self, id: str) -> InvestigationRecord | None:
        return self._rows.get(id)

    async def list(self, limit: int) -> list[InvestigationRecord]:
        rows = sorted(self._rows.values(), key=lambda r: (r.created_at, r.id), reverse=True)
        return rows[: min(limit, MAX_LIST)]


_INSERT = (
    "INSERT INTO investigations (id, request) VALUES (%s, %s) ON CONFLICT (id) DO NOTHING "
    "RETURNING id, request, status, result, created_at, completed_at"
)
_GET = "SELECT id, request, status, result, created_at, completed_at FROM investigations WHERE id = %s"
_LIST = (
    "SELECT id, request, status, result, created_at, completed_at FROM investigations "
    "ORDER BY created_at DESC, id DESC LIMIT %s"
)


class PGInvestigationStore:
    """InvestigationStore on the aiops database."""

    def __init__(self, pool: AsyncConnectionPool) -> None:
        self._pool = pool

    async def create(self, id: str, request: dict[str, Any]) -> tuple[InvestigationRecord, bool]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                _INSERT,
                (id, Jsonb(request)),
            )
            row = await cur.fetchone()
            if row is not None:
                return InvestigationRecord.model_validate(row), True
            await cur.execute(_GET, (id,))
            existing = await cur.fetchone()
        if existing is None:  # deleted between the two statements
            raise LookupError(f"investigation {id} vanished during create")
        return InvestigationRecord.model_validate(existing), False

    async def get(self, id: str) -> InvestigationRecord | None:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_GET, (id,))
            row = await cur.fetchone()
        return InvestigationRecord.model_validate(row) if row else None

    async def list(self, limit: int) -> list[InvestigationRecord]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(
                _LIST,
                (min(limit, MAX_LIST),),
            )
            rows = await cur.fetchall()
        return [InvestigationRecord.model_validate(r) for r in rows]


async def check_embedding_dimension(conn: AsyncConnection[Any], expected: int) -> None:
    """Raises DimensionMismatchError unless kb_chunks.embedding is vector(expected): a provider of
    another dimension would write vectors the column rejects or, worse, compare unlike vectors."""
    cur = await conn.execute(
        "SELECT atttypmod FROM pg_attribute WHERE attrelid = 'kb_chunks'::regclass AND attname = 'embedding'"
    )
    row = await cur.fetchone()
    actual = row[0] if row else None
    if actual != expected:
        raise DimensionMismatchError(
            f"the embedding provider's dimension is {expected} but kb_chunks.embedding is vector({actual}); "
            "a new dimension needs a migration and a reindex (docs/architecture/ai-service.md)"
        )
