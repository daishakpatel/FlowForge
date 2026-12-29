"""Investigations run in the background through the API (task 06.05, §4 and §8): status polling,
persisted steps and results, idempotency by investigation_id, resume after a crash."""

import asyncio
from typing import Any

import httpx
import pytest

from aiops.api.app import create_app
from aiops.api.investigations import InvestigationRunner, deps_factory
from aiops.core.config import Settings
from aiops.core.metrics import Metrics
from aiops.db.store import MemoryInvestigationStore
from aiops.graph.graph import NODES
from aiops.kb.store import MemoryKBStore
from aiops.providers.mock import HashEmbedding, ScriptedLLM
from conftest import incident, load_incident

KEY = "test-service-key"
AUTH = {"Authorization": f"Bearer {KEY}"}


class World:
    """The app over a memory store whose runner investigates fixture name."""

    def __init__(self, name: str) -> None:
        self.fixture = load_incident(name)
        self.store = MemoryInvestigationStore()
        self.metrics = Metrics()
        self.runs = 0

    async def start(self) -> None:
        async def deps(investigation_id: str) -> Any:
            return (await incident(self.fixture)).deps

        made: dict[str, Any] = {}

        def deps_for(investigation_id: str) -> Any:
            self.runs += 1
            return made[investigation_id]

        self._prepare = deps
        self._made = made
        self.runner = InvestigationRunner(self.store, deps_for, self.metrics)
        app = create_app(Settings.load({"FF_AI_SERVICE_KEY": KEY}), store=self.store, metrics=self.metrics,
                         runner=self.runner)  # fmt: skip
        self.http = httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://aiops.test")

    async def post(self, investigation_id: str) -> httpx.Response:
        self._made.setdefault(investigation_id, await self._prepare(investigation_id))
        body = {"investigation_id": investigation_id, "requested_by": "flowforge"} | self.fixture["request"]
        return await self.http.post("/ai/v1/investigations", json=body, headers=AUTH)

    async def get(self, investigation_id: str) -> dict[str, Any]:
        resp = await self.http.get(f"/ai/v1/investigations/{investigation_id}", headers=AUTH)
        assert resp.status_code == 200
        view: dict[str, Any] = resp.json()
        return view


async def _world(name: str = "worker-lost") -> World:
    w = World(name)
    await w.start()
    return w


async def test_an_accepted_investigation_runs_in_the_background_and_is_polled() -> None:
    w = await _world()
    accepted = await w.post("inv_bg1")
    assert accepted.status_code == 202
    assert accepted.json()["status"] == "pending"

    await w.runner.wait()
    view = await w.get("inv_bg1")
    assert view["status"] == "completed"
    assert view["completed_at"]
    assert view["result"]["status"] == "completed"
    assert sorted(p["action_type"] for p in view["result"]["proposals"]) == ["manual_check", "retry_task"]
    steps = w.store.steps["inv_bg1"]
    assert next(steps[i]["node"] for i in sorted(steps)) == "parse_request"
    assert {s["node"] for s in steps.values()} <= set(NODES)
    assert {e["ref_id"] for e in w.store.evidence["inv_bg1"]} >= {"worker:worker-2"}
    exported = w.metrics.registry.get_sample_value("flowforge_ai_investigations_total", {"outcome": "completed"})
    assert exported == 1


async def test_the_same_investigation_id_returns_the_result_without_running_again() -> None:
    w = await _world()
    await w.post("inv_idem")
    await w.runner.wait()
    first = await w.get("inv_idem")

    again = await w.post("inv_idem")
    await w.runner.wait()
    assert again.status_code == 202
    assert again.json() == {"investigation_id": "inv_idem", "status": "completed"}
    assert w.runs == 1
    assert await w.get("inv_idem") == first

    rec = await w.store.get("inv_idem")
    assert rec is not None
    w.runner.submit(rec.model_copy(update={"status": "pending"}))  # a stale read races a finished run
    await w.runner.wait()
    assert w.runs == 1  # the store refuses to begin it again


async def test_an_investigation_left_running_by_a_crash_is_resumed_at_startup() -> None:
    w = await _world()
    await w.store.create("inv_crash", w.fixture["request"])
    assert await w.store.begin("inv_crash")
    await w.store.add_step(
        "inv_crash", 0, "parse_request", {"stale": True}, *[w.store._rows["inv_crash"].created_at] * 2
    )
    w._made["inv_crash"] = await w._prepare("inv_crash")

    assert await w.runner.resume_unfinished() == 1
    await w.runner.wait()
    view = await w.get("inv_crash")
    assert view["status"] == "completed"
    assert "stale" not in w.store.steps["inv_crash"][0]["detail"]  # the restart recorded its steps again
    assert await w.runner.resume_unfinished() == 0


async def test_without_a_flowforge_key_the_investigation_fails_with_the_reason() -> None:
    store, metrics = MemoryInvestigationStore(), Metrics()
    deps = deps_factory(Settings.load({}), client=None, llm=ScriptedLLM([]), kb=MemoryKBStore(384),
                        embedder=HashEmbedding(), metrics=metrics)  # fmt: skip
    runner = InvestigationRunner(store, deps, metrics)
    rec, _ = await store.create("inv_nokey", {"question": "Why?", "requested_by": "ui"})
    runner.submit(rec)
    await runner.wait()
    stored = await store.get("inv_nokey")
    assert stored is not None
    assert stored.status == "failed"
    assert stored.result is not None
    assert "AI_FLOWFORGE_TOKEN" in " ".join(stored.result["limitations"])


async def test_a_stored_result_says_which_mode_produced_it() -> None:
    store, metrics = MemoryInvestigationStore(), Metrics()
    deps = deps_factory(Settings.load({}), client=None, llm=ScriptedLLM([]), kb=MemoryKBStore(384),
                        embedder=HashEmbedding(), metrics=metrics)  # fmt: skip
    runner = InvestigationRunner(store, deps, metrics, mode="mock")  # 07.03: the dashboard's mock/live badge
    rec, _ = await store.create("inv_mode", {"question": "Why?", "requested_by": "ui"})
    runner.submit(rec)
    await runner.wait()
    stored = await store.get("inv_mode")
    assert stored is not None
    assert stored.result is not None
    assert stored.result["mode"] == "mock"


async def test_an_unexpected_error_fails_the_investigation_without_detail() -> None:
    store, metrics = MemoryInvestigationStore(), Metrics()

    def broken(_: str) -> Any:
        raise RuntimeError("secret internals")

    runner = InvestigationRunner(store, broken, metrics)
    rec, _ = await store.create("inv_boom", {"question": "Why?", "requested_by": "ui"})
    runner.submit(rec)
    await runner.wait()
    stored = await store.get("inv_boom")
    assert stored is not None
    assert stored.status == "failed"
    assert stored.result is not None
    assert "secret internals" not in str(stored.result)


class _FlakyStore(MemoryInvestigationStore):
    """A memory store whose begin or add_step fails, as a database blip would."""

    def __init__(self, *, fail_begin: bool = False, fail_steps: bool = False) -> None:
        super().__init__()
        self.fail_begin, self.fail_steps = fail_begin, fail_steps

    async def begin(self, id: str) -> bool:
        if self.fail_begin:
            raise ConnectionError("the pool timed out")
        return await super().begin(id)

    async def add_step(self, *args: Any) -> None:
        if self.fail_steps:
            raise ConnectionError("the database restarted")
        await super().add_step(*args)


async def test_a_failure_to_record_steps_does_not_fail_the_investigation() -> None:
    store, inc = _FlakyStore(fail_steps=True), await incident(load_incident("worker-lost"))
    runner = InvestigationRunner(store, lambda _: inc.deps, Metrics())
    rec, _ = await store.create("inv_steps", inc.fixture["request"])
    runner.submit(rec)
    await runner.wait()
    stored = await store.get("inv_steps")
    assert stored is not None
    assert stored.status == "completed"


async def test_a_store_failure_at_the_start_is_logged_and_leaves_the_investigation_to_resume(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = _FlakyStore(fail_begin=True)
    runner = InvestigationRunner(store, lambda _: pytest.fail("must not build deps"), Metrics())
    rec, _ = await store.create("inv_blip", {"question": "Why?", "requested_by": "ui"})
    runner.submit(rec)
    await runner.wait()
    assert "could not start or store the investigation" in caplog.text
    assert [r.id for r in await store.unfinished(10)] == ["inv_blip"]


async def test_finish_refuses_a_status_that_is_not_final() -> None:
    store = MemoryInvestigationStore()
    await store.create("inv_x", {})
    with pytest.raises(ValueError, match="finished"):
        await store.finish("inv_x", "running", {}, [])


async def test_a_shutdown_mid_investigation_leaves_it_running_for_the_next_start(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Task 09.04 §S6: on SIGTERM the lifespan's runner.aclose cancels an investigation in flight; the
    store keeps it running (never failed or lost) and the next start resumes it to completion."""
    w = await _world()
    started = asyncio.Event()

    async def hang(investigation_id: str, request: dict[str, Any]) -> Any:
        started.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(w.runner, "_investigate", hang)
    assert (await w.post("inv_term")).status_code == 202
    await asyncio.wait_for(started.wait(), 5)
    await asyncio.wait_for(w.runner.aclose(), 5)
    rec = await w.store.get("inv_term")
    assert rec is not None
    assert rec.status == "running"

    restarted = InvestigationRunner(w.store, lambda i: w._made[i], w.metrics)
    assert await restarted.resume_unfinished() == 1
    await restarted.wait()
    assert (await w.get("inv_term"))["status"] == "completed"
