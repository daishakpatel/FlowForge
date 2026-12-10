"""FlowForgeClient (task 06.04 §8): envelopes, headers, retries on 5xx and connection errors,
429 backoff with Retry-After, timeouts, and that it can only GET internal read routes."""

import httpx
import pytest

from aiops.tools.client import Fact, Facts, FlowForgeClient, FlowForgeError
from conftest import ATT, RUN, TASK, FakeFlowForge


async def test_a_fact_and_a_list_are_parsed(ff: FakeFlowForge) -> None:
    async with ff.client() as c:
        run = await c.get(f"/internal/v1/runs/{RUN}")
        attempts = await c.get(f"/internal/v1/tasks/{TASK}/attempts")
    assert isinstance(run, Fact)
    assert (run.evidence_ref, run.source) == (f"run:{RUN}", "postgres")
    assert isinstance(attempts, Facts)
    assert [i.evidence_ref for i in attempts.items] == [f"attempt:{ATT}"]


async def test_it_sends_the_key_the_investigation_and_the_query(ff: FakeFlowForge) -> None:
    async with ff.client() as c:
        await c.get(f"/internal/v1/attempts/{ATT}/logs", {"tail": 50}, investigation_id="inv_1")
    [req] = ff.requests
    assert req.method == "GET"
    assert req.headers["Authorization"] == "Bearer ff_key_secret"
    assert req.headers["X-FlowForge-Investigation-ID"] == "inv_1"
    assert req.url.params["tail"] == "50"


@pytest.mark.parametrize(
    ("status", "code"),
    [(404, "not_found"), (400, "invalid_argument"), (401, "unauthorized"), (403, "unauthorized")],
)
async def test_client_errors_are_not_retried(ff: FakeFlowForge, status: int, code: str) -> None:
    ff.responder = lambda _: httpx.Response(status, json={"error": {"code": "X", "message": "nope"}})
    async with ff.client() as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get(f"/internal/v1/runs/{RUN}")
    assert (e.value.code, e.value.status) == (code, status)
    assert "nope" in str(e.value)
    assert len(ff.requests) == 1


async def test_5xx_is_retried_with_bounded_backoff(ff: FakeFlowForge) -> None:
    answers = iter([503, 502, 200])

    def respond(req: httpx.Request) -> httpx.Response:
        status = next(answers)
        return httpx.Response(status, json=ff.routes[req.url.path] if status == 200 else {})

    ff.responder = respond
    async with ff.client(max_attempts=3) as c:
        fact = await c.get(f"/internal/v1/runs/{RUN}")
    assert isinstance(fact, Fact)
    assert len(ff.requests) == 3
    assert len(ff.sleeps) == 2
    assert all(0 <= s <= 2.0 for s in ff.sleeps)


async def test_persistent_5xx_is_unavailable(ff: FakeFlowForge) -> None:
    ff.responder = lambda _: httpx.Response(500)
    async with ff.client(max_attempts=3) as c:
        with pytest.raises(FlowForgeError, match="500") as e:
            await c.get("/internal/v1/db/health")
    assert e.value.code == "unavailable"
    assert len(ff.requests) == 3


async def test_429_waits_retry_after_capped(ff: FakeFlowForge) -> None:
    answers = iter([("2", 429), ("3600", 429), (None, 200)])

    def respond(req: httpx.Request) -> httpx.Response:
        after, status = next(answers)
        headers = {"Retry-After": after} if after else {}
        return httpx.Response(status, headers=headers, json=ff.routes[req.url.path] if status == 200 else {})

    ff.responder = respond
    async with ff.client(max_attempts=3, max_backoff_s=5.0) as c:
        await c.get("/internal/v1/db/health")
    assert ff.sleeps == [2.0, 5.0]


async def test_persistent_429_is_rate_limited(ff: FakeFlowForge) -> None:
    ff.responder = lambda _: httpx.Response(429, headers={"Retry-After": "1"})
    async with ff.client(max_attempts=2) as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get("/internal/v1/db/health")
    assert e.value.code == "rate_limited"


async def test_a_timeout_is_reported_not_retried(ff: FakeFlowForge) -> None:
    def respond(req: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("slow", request=req)

    ff.responder = respond
    async with ff.client() as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get("/internal/v1/db/health")
    assert e.value.code == "timeout"
    assert len(ff.requests) == 1


async def test_connection_errors_are_retried_then_unavailable(ff: FakeFlowForge) -> None:
    def respond(req: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=req)

    ff.responder = respond
    async with ff.client(max_attempts=3) as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get("/internal/v1/db/health")
    assert e.value.code == "unavailable"
    assert len(ff.requests) == 3


@pytest.mark.parametrize("body", [b"not json", b'{"data": 1}', b'{"items": "x"}'])
async def test_an_unexpected_body_is_a_bad_response(ff: FakeFlowForge, body: bytes) -> None:
    ff.responder = lambda _: httpx.Response(200, content=body)
    async with ff.client() as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get("/internal/v1/db/health")
    assert e.value.code == "bad_response"


@pytest.mark.parametrize(
    "path",
    [
        "http://evil.test/x",
        "/api/v1/runs",
        "/internal/v1/../api/v1/runs",
        "//evil.test/internal/v1/runs",
        "/internal/v1/runs/%2e%2e/%2E%2E/api/v1/runs",
        "/internal/v1/runs/x%2fy",
    ],
)
async def test_only_internal_read_paths_are_requested(ff: FakeFlowForge, path: str) -> None:
    async with ff.client() as c:
        with pytest.raises(FlowForgeError) as e:
            await c.get(path)
    assert e.value.code == "invalid_argument"
    assert ff.requests == []


def test_the_client_can_only_get() -> None:
    public = {n for n in vars(FlowForgeClient) if not n.startswith("_")}
    assert public == {"get", "aclose", "from_settings"}
