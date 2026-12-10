"""The provider contracts (task 06.01): what every LLM and embedding provider offers.

Everything that needs a model takes an LLMProvider or EmbeddingProvider by injection, so tests and
mock mode run without a network (FR-AI-02). Failures are ProviderError with a retryable flag.
"""

import json
from collections.abc import Sequence
from typing import Any, Literal, Protocol, runtime_checkable

from pydantic import BaseModel, Field

from aiops.core.errors import ProviderError

Role = Literal["system", "user", "assistant", "tool"]
StopReason = Literal["end", "tool_use", "max_tokens"]


class ToolCall(BaseModel):
    """A tool the model asked to call, with its parsed arguments."""

    id: str
    name: str
    arguments: dict[str, Any]


class Message(BaseModel):
    """One conversation message. An assistant message may carry tool calls; a tool message
    answers the call tool_call_id."""

    role: Role
    content: str = ""
    tool_calls: list[ToolCall] = Field(default_factory=list)
    tool_call_id: str | None = None


class ToolSpec(BaseModel):
    """A tool the model may call: its JSON Schema input."""

    name: str
    description: str
    input_schema: dict[str, Any]


class Usage(BaseModel):
    input_tokens: int = 0
    output_tokens: int = 0


class LLMResponse(BaseModel):
    """A completion: text, tool calls, and parsed when a schema was asked for."""

    text: str = ""
    tool_calls: list[ToolCall] = Field(default_factory=list)
    parsed: dict[str, Any] | None = None
    stop_reason: StopReason = "end"
    usage: Usage = Field(default_factory=Usage)
    model: str = ""


class LLMProvider(Protocol):
    """A chat model. complete raises ProviderError; with schema, the response's parsed is the
    JSON object the model returned (structured output)."""

    name: str

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse: ...


@runtime_checkable
class EmbeddingProvider(Protocol):
    """Embeds texts as vectors of dimension floats (the kb_chunks.embedding column's)."""

    name: str
    dimension: int

    async def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


def parse_structured(text: str, provider: str) -> dict[str, Any]:
    """The JSON object of a structured-output response; anything else is a permanent error."""
    try:
        value = json.loads(text)
    except json.JSONDecodeError as e:
        raise ProviderError(f"structured output is not JSON: {e.msg}", provider=provider, retryable=False) from None
    if not isinstance(value, dict):
        raise ProviderError("structured output is not a JSON object", provider=provider, retryable=False)
    return value


def retryable_status(status: int) -> bool:
    """Whether an HTTP status may succeed on retry: timeout, conflict, rate limit, server error."""
    return status in (408, 409, 429) or status >= 500
