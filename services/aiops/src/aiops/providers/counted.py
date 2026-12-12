"""Provider call counting (task 08.02): flowforge_ai_provider_calls_total{provider,outcome}.

counted wraps the LLM and embedding providers so every call is counted once, by the provider's
name and its outcome: ok, retryable or permanent (the ProviderError's flag; any other exception,
a cancellation included, is permanent). Retries are calls of their own.
"""

from collections.abc import Sequence
from typing import Any

from aiops.core.errors import ProviderError
from aiops.core.metrics import Metrics
from aiops.providers.base import EmbeddingProvider, LLMProvider, LLMResponse, Message, ToolSpec


class _CountedLLM:
    def __init__(self, inner: LLMProvider, metrics: Metrics) -> None:
        self.inner, self.metrics, self.name = inner, metrics, inner.name

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        try:
            response = await self.inner.complete(messages, tools, schema)
        except ProviderError as e:
            self.metrics.provider_calls.labels(self.name, "retryable" if e.retryable else "permanent").inc()
            raise
        except BaseException:  # cancelled, timed out or an unwrapped SDK error: still one call
            self.metrics.provider_calls.labels(self.name, "permanent").inc()
            raise
        self.metrics.provider_calls.labels(self.name, "ok").inc()
        return response


class _CountedEmbedding:
    def __init__(self, inner: EmbeddingProvider, metrics: Metrics) -> None:
        self.inner, self.metrics = inner, metrics
        self.name, self.dimension = inner.name, inner.dimension

    async def embed(self, texts: Sequence[str]) -> list[list[float]]:
        try:
            vectors = await self.inner.embed(texts)
        except ProviderError as e:
            self.metrics.provider_calls.labels(self.name, "retryable" if e.retryable else "permanent").inc()
            raise
        except BaseException:  # cancelled, timed out or an unwrapped SDK error: still one call
            self.metrics.provider_calls.labels(self.name, "permanent").inc()
            raise
        self.metrics.provider_calls.labels(self.name, "ok").inc()
        return vectors


def counted(llm: LLMProvider, embedder: EmbeddingProvider, metrics: Metrics) -> tuple[LLMProvider, EmbeddingProvider]:
    """llm and embedder, with every call counted in metrics."""
    return _CountedLLM(llm, metrics), _CountedEmbedding(embedder, metrics)
