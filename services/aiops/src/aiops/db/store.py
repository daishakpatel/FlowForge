"""Investigation persistence (tasks 06.01, 06.05): investigations are stored from the moment they
are requested, so request handlers keep no state; the runner (api/investigations.py) moves them to
running, records each graph step in investigation_steps and stores the result.

InvestigationStore is the seam; PGInvestigationStore is the aiops database's, MemoryInvestigationStore
serves tests and a service started without AI_DB_URL (dev only: nothing survives a restart).
"""

import builtins
from datetime import UTC, datetime
from typing import Any, Literal, Protocol, get_args

from psycopg import AsyncConnection
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import AsyncConnectionPool
from pydantic import BaseModel

from aiops.core.errors import DimensionMismatchError

InvestigationStatus = Literal["pending", "running", "completed", "insufficient_evidence", "failed"]
FINISHED: frozenset[str] = frozenset(get_args(InvestigationStatus)) - {"pending", "running"}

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

    async def begin(self, id: str) -> bool:
        """Marks a pending or running investigation running and forgets its steps (a restart after
        a crash records them again). False when it is finished or unknown: it must not run."""
        ...

    async def add_step(
        self, id: str, idx: int, node: str, detail: dict[str, Any], started_at: datetime, finished_at: datetime
    ) -> None:
        """Records step idx of a running investigation (replacing a step of an earlier attempt)."""
        ...

    async def finish(
        self, id: str, status: str, result: dict[str, Any], evidence: builtins.list[dict[str, Any]]
    ) -> None:
        """Stores a running investigation's result; status is one of FINISHED."""
        ...

    async def unfinished(self, limit: int) -> builtins.list[InvestigationRecord]:
        """The oldest pending or running investigations, at most min(limit, MAX_LIST)."""
        ...


class MemoryInvestigationStore:
    """InvestigationStore in memory (tests; a service without AI_DB_URL)."""

    def __init__(self) -> None:
        self._rows: dict[str, InvestigationRecord] = {}
        self.steps: dict[str, dict[int, dict[str, Any]]] = {}
        self.evidence: dict[str, builtins.list[dict[str, Any]]] = {}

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

    async def begin(self, id: str) -> bool:
        rec = self._rows.get(id)
        if rec is None or rec.status in FINISHED:
            return False
        self._rows[id] = rec.model_copy(update={"status": "running"})
        self.steps[id] = {}
        return True

    async def add_step(
        self, id: str, idx: int, node: str, detail: dict[str, Any], started_at: datetime, finished_at: datetime
    ) -> None:
        step = {"node": node, "detail": detail, "started_at": started_at, "finished_at": finished_at}
        self.steps.setdefault(id, {})[idx] = step

    async def finish(
        self, id: str, status: str, result: dict[str, Any], evidence: builtins.list[dict[str, Any]]
    ) -> None:
        if status not in FINISHED:
            raise ValueError(f"{status!r} is not a finished status")
        rec = self._rows.get(id)
        if rec is None or rec.status != "running":
            return
        update = {"status": status, "result": result, "completed_at": datetime.now(UTC)}
        self._rows[id] = rec.model_copy(update=update)
        self.evidence[id] = evidence

    async def unfinished(self, limit: int) -> builtins.list[InvestigationRecord]:
        rows = sorted((r for r in self._rows.values() if r.status not in FINISHED), key=lambda r: (r.created_at, r.id))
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
_BEGIN = "UPDATE investigations SET status = 'running' WHERE id = %s AND status IN ('pending', 'running')"
_FORGET_STEPS = "DELETE FROM investigation_steps WHERE investigation_id = %s"
_STEP = (
    "INSERT INTO investigation_steps (investigation_id, step_idx, node, detail, started_at, finished_at) "
    "VALUES (%s, %s, %s, %s, %s, %s) ON CONFLICT (investigation_id, step_idx) DO UPDATE SET "
    "node = EXCLUDED.node, detail = EXCLUDED.detail, started_at = EXCLUDED.started_at, "
    "finished_at = EXCLUDED.finished_at"
)
_FINISH = (
    "UPDATE investigations SET status = %s, result = %s, evidence = %s, completed_at = now() "
    "WHERE id = %s AND status = 'running'"
)
_UNFINISHED = (
    "SELECT id, request, status, result, created_at, completed_at FROM investigations "
    "WHERE status IN ('pending', 'running') ORDER BY created_at, id LIMIT %s"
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

    async def begin(self, id: str) -> bool:
        async with self._pool.connection() as conn, conn.transaction():
            cur = await conn.execute(_BEGIN, (id,))
            if cur.rowcount != 1:
                return False
            await conn.execute(_FORGET_STEPS, (id,))
        return True

    async def add_step(
        self, id: str, idx: int, node: str, detail: dict[str, Any], started_at: datetime, finished_at: datetime
    ) -> None:
        async with self._pool.connection() as conn:
            await conn.execute(_STEP, (id, idx, node, Jsonb(detail), started_at, finished_at))

    async def finish(
        self, id: str, status: str, result: dict[str, Any], evidence: builtins.list[dict[str, Any]]
    ) -> None:
        if status not in FINISHED:
            raise ValueError(f"{status!r} is not a finished status")
        async with self._pool.connection() as conn:
            await conn.execute(_FINISH, (status, Jsonb(result), Jsonb(evidence), id))

    async def unfinished(self, limit: int) -> builtins.list[InvestigationRecord]:
        async with self._pool.connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            await cur.execute(_UNFINISHED, (min(limit, MAX_LIST),))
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
