"""Adapters for OpenAI-compatible endpoints (AI_MODE=live): chat completions (AI_LLM_PROVIDER=
openai_compat) and embeddings (AI_EMBED_PROVIDER=openai), over plain HTTP to AI_OPENAI_BASE_URL.
Imported only by the factory in live mode.
"""

import json
from collections.abc import Sequence
from typing import Any

import httpx

from aiops.core.errors import ProviderError
from aiops.providers.base import (
    LLMResponse,
    Message,
    StopReason,
    ToolCall,
    ToolSpec,
    Usage,
    parse_structured,
    retryable_status,
)

_STOP: dict[str, StopReason] = {"tool_calls": "tool_use", "length": "max_tokens"}


def _client(base_url: str | None, api_key: str | None, timeout_s: float) -> httpx.AsyncClient:
    if not base_url:
        raise ValueError("an OpenAI-compatible endpoint needs a base URL")
    headers = {"Authorization": f"Bearer {api_key}"} if api_key else {}
    return httpx.AsyncClient(base_url=base_url, headers=headers, timeout=timeout_s)


async def _post(client: httpx.AsyncClient, provider: str, path: str, body: dict[str, Any]) -> dict[str, Any]:
    try:
        resp = await client.post(path, json=body)
    except httpx.TransportError as e:
        raise ProviderError(f"{provider}: {type(e).__name__}", provider=provider, retryable=True) from e
    if resp.status_code >= 400:
        raise ProviderError(
            f"{provider}: HTTP {resp.status_code}", provider=provider, retryable=retryable_status(resp.status_code)
        )
    data: dict[str, Any] = resp.json()
    return data


class OpenAICompatLLM:
    """LLMProvider over an OpenAI-compatible /chat/completions endpoint."""

    name = "openai_compat"

    def __init__(
        self,
        model: str,
        max_tokens: int,
        client: httpx.AsyncClient | None = None,
        base_url: str | None = None,
        api_key: str | None = None,
        timeout_s: float = 60,
    ) -> None:
        self.model = model
        self.max_tokens = max_tokens
        self._client = client or _client(base_url, api_key, timeout_s)

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        body: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "messages": [_message(m) for m in messages],
        }
        if tools:
            body["tools"] = [
                {
                    "type": "function",
                    "function": {"name": t.name, "description": t.description, "parameters": t.input_schema},
                }
                for t in tools
            ]
        if schema is not None:
            body["response_format"] = {
                "type": "json_schema",
                "json_schema": {"name": "result", "schema": schema, "strict": True},
            }
        data = await _post(self._client, self.name, "chat/completions", body)
        try:
            choice = data["choices"][0]
            msg = choice["message"]
            calls = [
                ToolCall(
                    id=c["id"], name=c["function"]["name"], arguments=json.loads(c["function"]["arguments"] or "{}")
                )
                for c in msg.get("tool_calls") or []
            ]
        except (KeyError, IndexError, TypeError, json.JSONDecodeError) as e:
            raise ProviderError(
                f"{self.name}: malformed response ({type(e).__name__})", provider=self.name, retryable=False
            ) from None
        text = msg.get("content") or ""
        stop = _STOP.get(choice.get("finish_reason") or "", "end")
        usage = data.get("usage") or {}
        return LLMResponse(
            text=text,
            tool_calls=calls,
            parsed=parse_structured(text, self.name) if schema is not None and stop == "end" else None,
            stop_reason=stop,
            usage=Usage(input_tokens=usage.get("prompt_tokens", 0), output_tokens=usage.get("completion_tokens", 0)),
            model=data.get("model", self.model),
        )


def _message(m: Message) -> dict[str, Any]:
    if m.role == "tool":
        return {"role": "tool", "tool_call_id": m.tool_call_id, "content": m.content}
    out: dict[str, Any] = {"role": m.role, "content": m.content}
    if m.tool_calls:
        out["tool_calls"] = [
            {"id": c.id, "type": "function", "function": {"name": c.name, "arguments": json.dumps(c.arguments)}}
            for c in m.tool_calls
        ]
    return out


class OpenAIEmbedding:
    """EmbeddingProvider over an OpenAI-compatible /embeddings endpoint, asking for dimension."""

    name = "openai"

    def __init__(
        self,
        model: str,
        dimension: int,
        client: httpx.AsyncClient | None = None,
        base_url: str | None = None,
        api_key: str | None = None,
        timeout_s: float = 60,
    ) -> None:
        self.model = model
        self.dimension = dimension
        self._client = client or _client(base_url, api_key, timeout_s)

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        data = await _post(
            self._client,
            self.name,
            "embeddings",
            {"model": self.model, "input": list(texts), "dimensions": self.dimension},
        )
        try:
            vectors = [d["embedding"] for d in sorted(data["data"], key=lambda d: d["index"])]
        except (KeyError, TypeError) as e:
            raise ProviderError(
                f"{self.name}: malformed response ({type(e).__name__})", provider=self.name, retryable=False
            ) from None
        if len(vectors) != len(texts) or any(len(v) != self.dimension for v in vectors):
            raise ProviderError(
                f"{self.name}: expected {len(texts)} vectors of {self.dimension}", provider=self.name, retryable=False
            )
        return vectors
