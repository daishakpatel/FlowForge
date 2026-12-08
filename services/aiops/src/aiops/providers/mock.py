"""Deterministic providers (task 06.01): the default in Compose (AI_MODE=mock) and in every test.

- MockLLM answers from fixture files named by a hash of the prompt, so a demo works without keys.
- ScriptedLLM answers from a queue and records every prompt, so tests drive the graph's branches.
- HashEmbedding embeds by hashing tokens into a fixed-size vector: texts sharing words are close.
"""

import hashlib
import json
import math
import re
from collections import deque
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from aiops.core.errors import ProviderError
from aiops.providers.base import LLMResponse, Message, ToolSpec

FIXTURES = Path(__file__).parent / "fixtures"


class MockLLM:
    """Answers each prompt with fixtures/<key>.json (an LLMResponse) when it exists, else a
    deterministic text naming the key, so a missing fixture is easy to add. Same prompt, same
    answer, on every machine."""

    name = "mock"

    def __init__(self, fixtures: Path = FIXTURES) -> None:
        self.fixtures = fixtures

    @staticmethod
    def key(messages: Sequence[Message], tools: Sequence[ToolSpec] | None, schema: dict[str, Any] | None) -> str:
        """The fixture key: SHA-256 (16 hex) of the canonical prompt, tools and schema."""
        canonical = json.dumps(
            {
                "messages": [m.model_dump() for m in messages],
                "tools": [t.model_dump() for t in tools or []],
                "schema": schema,
            },
            sort_keys=True,
            separators=(",", ":"),
        )
        return hashlib.sha256(canonical.encode()).hexdigest()[:16]

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        k = self.key(messages, tools, schema)
        path = self.fixtures / f"{k}.json"
        if path.is_file():
            return LLMResponse.model_validate_json(path.read_text())
        return LLMResponse(text=f"mock response {k} (add fixtures/{k}.json to script it)", model="mock")


@dataclass(frozen=True)
class Call:
    """One prompt a ScriptedLLM received."""

    messages: list[Message]
    tools: list[ToolSpec] | None
    schema: dict[str, Any] | None


class ScriptedLLM:
    """A test helper: returns (or raises) the scripted responses in order and records each call.

    Running out of responses is an AssertionError: the test scripted fewer turns than ran.
    """

    name = "scripted"

    def __init__(self, responses: Iterable[LLMResponse | ProviderError]) -> None:
        self._queue = deque(responses)
        self.calls: list[Call] = []

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        self.calls.append(Call(list(messages), list(tools) if tools is not None else None, schema))
        if not self._queue:
            raise AssertionError(f"ScriptedLLM ran out of responses after {len(self.calls) - 1} calls")
        item = self._queue.popleft()
        if isinstance(item, ProviderError):
            raise item
        return item


_TOKEN = re.compile(r"[a-z0-9]+")


class HashEmbedding:
    """A bag of hashed tokens, L2-normalized: each lower-cased word adds ±1 to one of dimension
    slots (BLAKE2b), so texts sharing words have a high cosine and unrelated texts about 0.
    Deterministic and offline; no semantics beyond shared words."""

    name = "hash"

    def __init__(self, dimension: int = 384) -> None:
        if dimension < 1:
            raise ValueError("dimension must be positive")
        self.dimension = dimension

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        return [self._one(t) for t in texts]

    def _one(self, text: str) -> list[float]:
        v = [0.0] * self.dimension
        for token in _TOKEN.findall(text.lower()):
            h = hashlib.blake2b(token.encode(), digest_size=8).digest()
            v[int.from_bytes(h[:4], "big") % self.dimension] += 1.0 if h[4] & 1 else -1.0
        norm = math.sqrt(sum(x * x for x in v))
        return [x / norm for x in v] if norm else v
