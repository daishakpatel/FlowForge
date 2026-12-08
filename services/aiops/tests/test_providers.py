"""Provider contract tests (task 06.01 §8): the mocks and the live adapters (HTTP mocked) behave alike."""

import json
import math
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
import httpx2
import pytest
from anthropic import AsyncAnthropic

from aiops.core.config import Settings
from aiops.core.errors import ProviderError
from aiops.providers.anthropic import AnthropicLLM
from aiops.providers.base import LLMProvider, LLMResponse, Message, ToolCall, ToolSpec
from aiops.providers.factory import build_providers
from aiops.providers.mock import HashEmbedding, MockLLM, ScriptedLLM
from aiops.providers.openai_compat import OpenAICompatLLM, OpenAIEmbedding

TOOL = ToolSpec(
    name="get_run",
    description="Read one workflow run",
    input_schema={"type": "object", "properties": {"run_id": {"type": "string"}}, "required": ["run_id"]},
)
SCHEMA = {
    "type": "object",
    "properties": {"answer": {"type": "string"}},
    "required": ["answer"],
    "additionalProperties": False,
}
PROMPT = [Message(role="system", content="You investigate."), Message(role="user", content="Why did run_1 fail?")]

# What each case answers: kind -> (status, body) per provider's wire format.
ANTHROPIC = {
    "text": (200, {"content": [{"type": "text", "text": "hello"}], "stop_reason": "end_turn"}),
    "tool": (
        200,
        {
            "content": [{"type": "tool_use", "id": "toolu_1", "name": "get_run", "input": {"run_id": "run_1"}}],
            "stop_reason": "tool_use",
        },
    ),
    "schema": (200, {"content": [{"type": "text", "text": '{"answer": "x"}'}], "stop_reason": "end_turn"}),
    "rate_limited": (429, {"type": "error", "error": {"type": "rate_limit_error", "message": "slow down"}}),
    "bad_request": (400, {"type": "error", "error": {"type": "invalid_request_error", "message": "bad"}}),
}
OPENAI = {
    "text": (200, {"choices": [{"message": {"role": "assistant", "content": "hello"}, "finish_reason": "stop"}]}),
    "tool": (
        200,
        {
            "choices": [
                {
                    "message": {
                        "role": "assistant",
                        "content": None,
                        "tool_calls": [
                            {
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "get_run", "arguments": '{"run_id": "run_1"}'},
                            }
                        ],
                    },
                    "finish_reason": "tool_calls",
                }
            ]
        },
    ),
    "schema": (
        200,
        {"choices": [{"message": {"role": "assistant", "content": '{"answer": "x"}'}, "finish_reason": "stop"}]},
    ),
    "rate_limited": (429, {"error": {"message": "slow down"}}),
    "bad_request": (400, {"error": {"message": "bad"}}),
}
SCRIPTED: dict[str, LLMResponse | ProviderError] = {
    "text": LLMResponse(text="hello", stop_reason="end"),
    "tool": LLMResponse(
        tool_calls=[ToolCall(id="t1", name="get_run", arguments={"run_id": "run_1"})], stop_reason="tool_use"
    ),
    "schema": LLMResponse(text='{"answer": "x"}', parsed={"answer": "x"}, stop_reason="end"),
    "rate_limited": ProviderError("slow down", provider="scripted", retryable=True),
    "bad_request": ProviderError("bad", provider="scripted", retryable=False),
}


def _anthropic_body(body: dict[str, Any]) -> dict[str, Any]:
    if "content" not in body:
        return body
    return {
        "id": "msg_1",
        "type": "message",
        "role": "assistant",
        "model": "claude-opus-5-5",
        "stop_sequence": None,
        "usage": {"input_tokens": 10, "output_tokens": 5},
        **body,
    }


def make_anthropic(kind: str, seen: list[dict[str, Any]]) -> LLMProvider:
    status, body = ANTHROPIC[kind]

    def handler(req: httpx2.Request) -> httpx2.Response:
        seen.append(json.loads(req.content))
        return httpx2.Response(status, json=_anthropic_body(body))

    client = AsyncAnthropic(
        api_key="test", max_retries=0, http_client=httpx2.AsyncClient(transport=httpx2.MockTransport(handler))
    )
    return AnthropicLLM(model="claude-opus-5-5", max_tokens=1024, client=client)


def make_openai(kind: str, seen: list[dict[str, Any]]) -> LLMProvider:
    status, body = OPENAI[kind]

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(json.loads(req.content))
        return httpx.Response(
            status, json={"model": "m", "usage": {"prompt_tokens": 3, "completion_tokens": 2}, **body}
        )

    client = httpx.AsyncClient(base_url="http://llm.local/v1", transport=httpx.MockTransport(handler))
    return OpenAICompatLLM(model="m", max_tokens=1024, client=client)


def make_scripted(kind: str, seen: list[dict[str, Any]]) -> LLMProvider:
    return ScriptedLLM([SCRIPTED[kind]])


CASES: dict[str, Callable[[str, list[dict[str, Any]]], LLMProvider]] = {
    "scripted": make_scripted,
    "anthropic": make_anthropic,
    "openai_compat": make_openai,
}


@pytest.fixture(params=sorted(CASES))
def make(request: pytest.FixtureRequest) -> Callable[[str, list[dict[str, Any]]], LLMProvider]:
    return CASES[request.param]


async def test_contract_text(make: Callable[..., LLMProvider]) -> None:
    resp = await make("text", []).complete(PROMPT)
    assert resp.text == "hello"
    assert resp.tool_calls == []
    assert resp.stop_reason == "end"


async def test_contract_tool_call(make: Callable[..., LLMProvider]) -> None:
    seen: list[dict[str, Any]] = []
    resp = await make("tool", seen).complete(PROMPT, tools=[TOOL])
    assert [(c.name, c.arguments) for c in resp.tool_calls] == [("get_run", {"run_id": "run_1"})]
    assert resp.stop_reason == "tool_use"
    if seen:  # a live adapter sent the tool definition
        assert "get_run" in json.dumps(seen[0]["tools"])


async def test_contract_structured_output(make: Callable[..., LLMProvider]) -> None:
    seen: list[dict[str, Any]] = []
    resp = await make("schema", seen).complete(PROMPT, schema=SCHEMA)
    assert resp.parsed == {"answer": "x"}
    if seen:  # a live adapter asked for the schema
        assert "answer" in json.dumps(seen[0])


@pytest.mark.parametrize(("kind", "retryable"), [("rate_limited", True), ("bad_request", False)])
async def test_contract_errors_are_classified(make: Callable[..., LLMProvider], kind: str, retryable: bool) -> None:
    with pytest.raises(ProviderError) as e:
        await make(kind, []).complete(PROMPT)
    assert e.value.retryable is retryable


async def test_anthropic_sends_system_separately_and_refusal_is_permanent() -> None:
    seen: list[dict[str, Any]] = []
    await make_anthropic("text", seen).complete(PROMPT)
    assert seen[0]["system"] == "You investigate."
    assert [m["role"] for m in seen[0]["messages"]] == ["user"]
    ANTHROPIC["refused"] = (200, {"content": [], "stop_reason": "refusal"})
    try:
        with pytest.raises(ProviderError) as e:
            await make_anthropic("refused", []).complete(PROMPT)
        assert e.value.retryable is False
    finally:
        del ANTHROPIC["refused"]


async def test_mock_llm_is_deterministic_and_reads_fixtures(tmp_path: Path) -> None:
    key = MockLLM.key(PROMPT, None, None)
    (tmp_path / f"{key}.json").write_text(json.dumps({"text": "from the fixture", "stop_reason": "end"}))
    a, b = MockLLM(tmp_path), MockLLM(tmp_path)
    assert (await a.complete(PROMPT)).text == "from the fixture"
    other = [Message(role="user", content="something else")]
    r1, r2 = await a.complete(other), await b.complete(other)
    assert r1 == r2
    assert MockLLM.key(other, None, None) in r1.text
    assert MockLLM.key(PROMPT, [TOOL], None) != key  # tools are part of the key


async def test_scripted_llm_records_prompts_and_runs_out() -> None:
    s = ScriptedLLM([LLMResponse(text="one")])
    await s.complete(PROMPT, tools=[TOOL])
    assert s.calls[0].messages == PROMPT
    assert s.calls[0].tools == [TOOL]
    with pytest.raises(AssertionError):
        await s.complete(PROMPT)


def _cos(a: list[float], b: list[float]) -> float:
    return sum(x * y for x, y in zip(a, b, strict=True))


async def test_hash_embedding_gives_meaningful_similarity() -> None:
    e = HashEmbedding(384)
    a, b, c = await e.embed(
        [
            "scheduler leader election failed",
            "the scheduler failed its leader election",
            "kafka consumer lag on market ticks",
        ]
    )
    assert len(a) == e.dimension == 384
    assert math.isclose(math.sqrt(_cos(a, a)), 1.0)
    assert _cos(a, b) > _cos(a, c)
    assert (await HashEmbedding(384).embed(["scheduler leader election failed"]))[0] == a


async def test_embedding_contract_openai_matches_shape_and_errors() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        body = json.loads(req.content)
        if body["input"] == ["boom"]:
            return httpx.Response(503, json={"error": {"message": "down"}})
        return httpx.Response(
            200, json={"data": [{"index": i, "embedding": [0.0] * 384} for i in range(len(body["input"]))]}
        )

    oe = OpenAIEmbedding(
        model="embed",
        dimension=384,
        client=httpx.AsyncClient(base_url="http://llm.local/v1", transport=httpx.MockTransport(handler)),
    )
    for provider in (oe, HashEmbedding(384)):
        vecs = await provider.embed(["a", "b"])
        assert [len(v) for v in vecs] == [384, 384]
    with pytest.raises(ProviderError) as e:
        await oe.embed(["boom"])
    assert e.value.retryable is True


def test_mock_mode_never_imports_a_live_adapter() -> None:
    llm, emb = build_providers(Settings.load({}))
    assert isinstance(llm, MockLLM)
    assert isinstance(emb, HashEmbedding)
    code = (
        "import sys; from aiops.core.config import Settings; from aiops.providers.factory import build_providers; "
        "build_providers(Settings.load({})); "
        "live = ('anthropic', 'aiops.providers.anthropic', 'aiops.providers.openai_compat'); "
        "bad = [m for m in live if m in sys.modules]; "
        "assert not bad, bad"
    )
    subprocess.run([sys.executable, "-c", code], check=True)  # noqa: S603 - our own interpreter and code
