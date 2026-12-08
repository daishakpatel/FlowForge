"""The Claude adapter (AI_MODE=live, AI_LLM_PROVIDER=anthropic). Imported only by the factory in
live mode: mock mode never loads the SDK.

It calls the Messages API (beta namespace, for the server-side refusal fallback) with the system
prompt separate, tools as JSON-Schema tools, and a schema as structured output
(output_config.format). Credentials come from the SDK's own resolution (ANTHROPIC_API_KEY, or an
`ant auth login` profile). A refusal is a permanent ProviderError.
"""

from collections.abc import Sequence
from typing import Any

import anthropic
from anthropic import AsyncAnthropic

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

# On a policy refusal, the API re-serves the request on a fallback model it picks by category.
FALLBACK_BETA = "server-side-fallback-2026-07-01"

_STOP: dict[str, StopReason] = {"tool_use": "tool_use", "max_tokens": "max_tokens"}


class AnthropicLLM:
    """LLMProvider over Claude. client is injectable (tests mock its HTTP transport)."""

    name = "anthropic"

    def __init__(
        self, model: str, max_tokens: int, client: AsyncAnthropic | None = None, timeout_s: float = 60
    ) -> None:
        self.model = model
        self.max_tokens = max_tokens
        self._client = client or AsyncAnthropic(timeout=timeout_s)

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        params: dict[str, Any] = {
            "model": self.model,
            "max_tokens": self.max_tokens,
            "messages": _messages(messages),
            "betas": [FALLBACK_BETA],
            "fallbacks": "default",
        }
        system = "\n\n".join(m.content for m in messages if m.role == "system")
        if system:
            params["system"] = system
        if tools:
            params["tools"] = [
                {"name": t.name, "description": t.description, "input_schema": t.input_schema} for t in tools
            ]
        if schema is not None:
            params["output_config"] = {"format": {"type": "json_schema", "schema": schema}}
        try:
            resp = await self._client.beta.messages.create(**params)
        except anthropic.APIStatusError as e:
            raise ProviderError(
                f"anthropic: HTTP {e.status_code}", provider=self.name, retryable=retryable_status(e.status_code)
            ) from e
        except (anthropic.APITimeoutError, anthropic.APIConnectionError) as e:
            raise ProviderError(f"anthropic: {type(e).__name__}", provider=self.name, retryable=True) from e
        if resp.stop_reason == "refusal":
            category = getattr(resp.stop_details, "category", None) if getattr(resp, "stop_details", None) else None
            raise ProviderError(
                f"anthropic: refused ({category or 'no category'})", provider=self.name, retryable=False
            )
        text = "".join(b.text for b in resp.content if b.type == "text")
        calls = [ToolCall(id=b.id, name=b.name, arguments=dict(b.input)) for b in resp.content if b.type == "tool_use"]
        stop = _STOP.get(resp.stop_reason or "", "end")
        return LLMResponse(
            text=text,
            tool_calls=calls,
            parsed=parse_structured(text, self.name) if schema is not None and stop == "end" else None,
            stop_reason=stop,
            usage=Usage(input_tokens=resp.usage.input_tokens, output_tokens=resp.usage.output_tokens),
            model=resp.model,
        )


def _messages(messages: Sequence[Message]) -> list[dict[str, Any]]:
    """The Messages API's turns: system messages go to the system field; consecutive tool results
    become one user turn (all results of a parallel call together)."""
    out: list[dict[str, Any]] = []
    for m in messages:
        if m.role == "system":
            continue
        if m.role == "tool":
            block = {"type": "tool_result", "tool_use_id": m.tool_call_id, "content": m.content}
            if out and out[-1]["role"] == "user" and isinstance(out[-1]["content"], list):
                out[-1]["content"].append(block)
            else:
                out.append({"role": "user", "content": [block]})
        elif m.role == "assistant" and m.tool_calls:
            content: list[dict[str, Any]] = [{"type": "text", "text": m.content}] if m.content else []
            content += [{"type": "tool_use", "id": c.id, "name": c.name, "input": c.arguments} for c in m.tool_calls]
            out.append({"role": "assistant", "content": content})
        else:
            out.append({"role": m.role, "content": m.content})
    return out
