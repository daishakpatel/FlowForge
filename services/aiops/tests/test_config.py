"""Settings (task 06.01): defaults, validation and secret handling."""

import pytest

from aiops.core.config import Settings
from aiops.core.errors import ConfigError


def test_defaults_are_mock_mode() -> None:
    s = Settings.load({})
    assert s.mode == "mock"
    assert s.llm_provider == "mock"
    assert s.embed_provider == "hash"
    assert s.embed_dim == 384
    assert s.max_tool_calls == 12  # task 06.04's per-investigation tool-call budget


def test_reads_the_documented_variables() -> None:
    s = Settings.load(
        {
            "AI_MODE": "live",
            "AI_LLM_PROVIDER": "anthropic",
            "AI_EMBED_PROVIDER": "openai",
            "AI_OPENAI_BASE_URL": "http://llm.local/v1",
            "AI_EMBED_MODEL": "embed-small",
            "AI_DB_URL": "postgresql://aiops:secret@localhost:5432/aiops",
            "AI_FLOWFORGE_URL": "http://flowforge-api:8080",
            "AI_FLOWFORGE_TOKEN": "ff_tok",
            "FF_AI_SERVICE_KEY": "svc-key",
            "AI_MAX_TOKENS": "2048",
            "AI_TIMEOUT_S": "30",
        }
    )
    assert s.mode == "live"
    assert s.llm_provider == "anthropic"
    assert s.max_tokens == 2048
    assert s.timeout_s == 30
    assert s.service_key is not None
    assert s.service_key.get_secret_value() == "svc-key"


def test_secrets_never_print() -> None:
    s = Settings.load({"AI_DB_URL": "postgresql://aiops:hunter2@db/aiops", "FF_AI_SERVICE_KEY": "svc-key"})
    assert "hunter2" not in repr(s)
    assert "svc-key" not in repr(s)
    assert "hunter2" not in str(s.redacted())


@pytest.mark.parametrize(
    "env",
    [
        {"AI_MODE": "mock", "AI_LLM_PROVIDER": "anthropic"},  # a live provider in mock mode
        {"AI_MODE": "mock", "AI_EMBED_PROVIDER": "openai"},
        {"AI_MODE": "live", "AI_LLM_PROVIDER": "openai_compat"},  # no base URL
        {"AI_MODE": "bogus"},
        {"AI_MAX_TOKENS": "0"},
        {"AI_EMBED_DIM": "-1"},
    ],
)
def test_rejects_invalid_settings(env: dict[str, str]) -> None:
    with pytest.raises(ConfigError):
        Settings.load(env)
