"""Settings (task 06.01): defaults, validation and secret handling."""

from pathlib import Path

import pytest

from aiops.core.config import Settings
from aiops.core.errors import ConfigError
from aiops.tools.client import FlowForgeClient

# Task 09.01: secrets from files (Docker/Kubernetes secrets) and the CA for FlowForge over TLS.
FIXTURES = Path(__file__).parent / "fixtures"


def test_secret_files_are_read_and_trimmed(tmp_path: Path) -> None:
    f = tmp_path / "token"
    f.write_text("ff_from_file\n")
    s = Settings.load({"AI_FLOWFORGE_TOKEN_FILE": str(f)})
    assert s.flowforge_token is not None
    assert s.flowforge_token.get_secret_value() == "ff_from_file"
    assert "ff_from_file" not in str(s.redacted())


def test_secret_file_problems_name_the_variable(tmp_path: Path) -> None:
    f = tmp_path / "token"
    f.write_text("x")
    with pytest.raises(ConfigError, match="AI_FLOWFORGE_TOKEN or AI_FLOWFORGE_TOKEN_FILE"):
        Settings.load({"AI_FLOWFORGE_TOKEN": "x", "AI_FLOWFORGE_TOKEN_FILE": str(f)})
    with pytest.raises(ConfigError, match="AI_DB_URL_FILE"):
        Settings.load({"AI_DB_URL_FILE": str(tmp_path / "missing")})
    # An empty X is unset, as in the Go loader: X="" with X_FILE reads the file.
    assert Settings.load({"AI_FLOWFORGE_TOKEN": "", "AI_FLOWFORGE_TOKEN_FILE": str(f)}).flowforge_token is not None
    # Only secret settings take _FILE: a file for a plain setting is ignored, not read.
    assert Settings.load({"AI_MODE_FILE": str(f)}).mode == "mock"


def test_flowforge_ca_is_trusted_by_the_tools_client() -> None:
    s = Settings.load(
        {
            "AI_FLOWFORGE_URL": "https://api:8080",
            "AI_FLOWFORGE_TOKEN": "t",
            "AI_FLOWFORGE_CA": str(FIXTURES / "test-ca.pem"),
        }
    )
    client = FlowForgeClient.from_settings(s)
    ctx = client._http._transport._pool._ssl_context  # httpx keeps the SSL context here
    assert any(("commonName", "aiops-test-ca") in rdn for c in ctx.get_ca_certs() for rdn in c["subject"])


def test_flowforge_ca_must_be_readable(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="AI_FLOWFORGE_CA"):
        Settings.load({"AI_FLOWFORGE_CA": str(tmp_path / "nope.pem")})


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
