"""Builds the configured providers. Live adapters are imported here, lazily, and only in live mode:
AI_MODE=mock never loads an SDK or opens a connection (FR-AI-02)."""

from pathlib import Path

from aiops.core.config import Settings
from aiops.providers.base import EmbeddingProvider, LLMProvider
from aiops.providers.mock import FIXTURES, HashEmbedding, MockLLM


def build_providers(s: Settings, fixtures: Path = FIXTURES) -> tuple[LLMProvider, EmbeddingProvider]:
    """The LLM and embedding providers s selects."""
    llm: LLMProvider
    emb: EmbeddingProvider
    secret = s.openai_api_key.get_secret_value() if s.openai_api_key else None
    if s.mode == "live" and s.llm_provider == "anthropic":
        from aiops.providers.anthropic import AnthropicLLM

        llm = AnthropicLLM(model=s.llm_model, max_tokens=s.max_tokens, timeout_s=s.timeout_s)
    elif s.mode == "live" and s.llm_provider == "openai_compat":
        from aiops.providers.openai_compat import OpenAICompatLLM

        llm = OpenAICompatLLM(
            model=s.llm_model,
            max_tokens=s.max_tokens,
            base_url=s.openai_base_url,
            api_key=secret,
            timeout_s=s.timeout_s,
        )
    else:
        llm = MockLLM(fixtures)
    if s.mode == "live" and s.embed_provider == "openai":
        from aiops.providers.openai_compat import OpenAIEmbedding

        emb = OpenAIEmbedding(
            model=s.embed_model or "",
            dimension=s.embed_dim,
            base_url=s.openai_base_url,
            api_key=secret,
            timeout_s=s.timeout_s,
        )
    else:
        emb = HashEmbedding(s.embed_dim)
    return llm, emb
