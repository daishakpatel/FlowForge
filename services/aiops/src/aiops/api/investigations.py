"""Runs investigations in the background (task 06.05; FR-AI-09).

POST /ai/v1/investigations stores a pending investigation and hands it to the runner, which runs
the graph as an asyncio task and stores the result; GET polls it. Idempotency comes from the
store: begin() refuses a finished investigation, so the same investigation_id never runs twice
once it has a result. On startup the runner resumes every pending or running one: an
investigation whose process died is restarted from the beginning (the graph has no checkpoint;
its steps are recorded again). Stopping the service cancels running investigations, which stay
running and are resumed at the next start.
"""

import asyncio
import itertools
import logging
import time
from collections.abc import Callable
from datetime import datetime
from typing import Any

from aiops.core.config import Mode, Settings
from aiops.core.errors import AiopsError, ConfigError
from aiops.core.metrics import Metrics
from aiops.db.store import FINISHED, MAX_LIST, InvestigationRecord, InvestigationStore
from aiops.graph.graph import run_investigation
from aiops.graph.nodes import Deps, failed_result
from aiops.graph.schema import InvestigationResult
from aiops.kb.store import KBStore
from aiops.providers.base import EmbeddingProvider, LLMProvider
from aiops.tools.budget import Budget
from aiops.tools.client import FlowForgeClient
from aiops.tools.tools import Toolbox

MAX_CONCURRENT = 4
"""Investigations running at once per process; the rest wait (each is bounded by its budget)."""

DepsFactory = Callable[[str], Deps]
"""An investigation's tools and model, by investigation id; raises ConfigError when it cannot run."""

_log = logging.getLogger("aiops.investigations")


def deps_factory(
    settings: Settings,
    *,
    client: FlowForgeClient | None,
    llm: LLMProvider,
    kb: KBStore,
    embedder: EmbeddingProvider,
    metrics: Metrics,
) -> DepsFactory:
    """Deps for one investigation: a fresh budget over the shared client. Without a client (no
    AI_FLOWFORGE_TOKEN) every investigation fails with that reason instead of the service failing."""

    def build(investigation_id: str) -> Deps:
        if client is None:
            raise ConfigError("AI_FLOWFORGE_TOKEN is not set: the investigation tools need an ai-readonly key")
        box = Toolbox(
            client,
            kb=kb,
            embedder=embedder,
            budget=Budget.from_settings(settings),
            metrics=metrics,
            investigation_id=investigation_id,
        )
        return Deps(box, llm, metrics=metrics)

    return build


class InvestigationRunner:
    """Runs stored investigations as background tasks (see the module docstring)."""

    def __init__(
        self, store: InvestigationStore, deps_for: DepsFactory, metrics: Metrics, *, mode: Mode | None = None
    ) -> None:
        self._mode = mode  # stamped on every stored result (07.03)
        self._store = store
        self._deps_for = deps_for
        self._metrics = metrics
        self._slots = asyncio.Semaphore(MAX_CONCURRENT)
        self._tasks: dict[str, asyncio.Task[None]] = {}

    def submit(self, rec: InvestigationRecord) -> None:
        """Runs rec in the background unless it is finished or already running in this process."""
        if rec.status in FINISHED or rec.id in self._tasks:
            return
        task = asyncio.create_task(self._run(rec.id, rec.request), name=f"investigation {rec.id}")
        self._tasks[rec.id] = task
        task.add_done_callback(lambda _: self._tasks.pop(rec.id, None))

    async def resume_unfinished(self) -> int:
        """Submits every pending or running investigation (at most MAX_LIST); how many."""
        recs = await self._store.unfinished(MAX_LIST)
        for rec in recs:
            self.submit(rec)
        if recs:
            _log.info("resuming investigations", extra={"count": len(recs)})
        return len(recs)

    async def wait(self) -> None:
        """Returns once no investigation is running (tests)."""
        while self._tasks:
            await asyncio.gather(*self._tasks.values(), return_exceptions=True)

    async def aclose(self) -> None:
        """Cancels the running investigations; they stay running in the store and resume later."""
        for task in self._tasks.values():
            task.cancel()
        await asyncio.gather(*self._tasks.values(), return_exceptions=True)

    async def _run(self, id: str, request: dict[str, Any]) -> None:
        async with self._slots:
            try:
                if not await self._store.begin(id):
                    return
                started = time.monotonic()
                result = await self._investigate(id, request)
                if self._mode is not None:
                    result = result.model_copy(update={"mode": self._mode})
                evidence = [e.model_dump(mode="json") for e in result.evidence]
                await self._store.finish(id, result.status, result.model_dump(mode="json"), evidence)
            except Exception:  # noqa: BLE001 - a store failure is logged; the investigation resumes at restart
                _log.exception("could not start or store the investigation", extra={"investigation_id": id})
                return
        self._metrics.investigations.labels(outcome=result.status).inc()
        self._metrics.investigation_duration.observe(time.monotonic() - started)

    async def _investigate(self, id: str, request: dict[str, Any]) -> InvestigationResult:
        steps = itertools.count()

        async def on_step(node: str, detail: dict[str, Any], started_at: datetime, finished_at: datetime) -> None:
            try:
                await self._store.add_step(id, next(steps), node, detail, started_at, finished_at)
            except Exception:  # noqa: BLE001 - steps are a trace: losing one must not fail the investigation
                _log.warning("could not record a step", exc_info=True, extra={"investigation_id": id, "node": node})

        try:
            return await run_investigation(id, request, self._deps_for(id), on_step)
        except AiopsError as e:  # configuration, such as no FlowForge key: the reason is safe to show
            return failed_result(str(e))
        except Exception:  # noqa: BLE001 - a bug must still end the investigation as failed
            _log.exception("the investigation failed", extra={"investigation_id": id})
            return failed_result("The investigation failed unexpectedly; the service log has the details.")
