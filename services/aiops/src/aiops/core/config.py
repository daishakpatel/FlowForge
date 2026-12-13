"""Settings (task 06.01): the AI_* environment (00E §6), validated at startup.

Settings.load reads an explicit mapping (os.environ in the service), so tests never pick up the
developer's environment.
"""

from collections.abc import Mapping
from pathlib import Path
from typing import Any, Literal, Self

from pydantic import AliasChoices, Field, PositiveFloat, PositiveInt, SecretStr, ValidationError, model_validator
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource, SettingsConfigDict

from aiops.core.errors import ConfigError

Mode = Literal["mock", "live"]
LLMProviderName = Literal["mock", "anthropic", "openai_compat"]
EmbedProviderName = Literal["hash", "openai"]


def _env(name: str) -> Any:
    return Field(validation_alias=AliasChoices(name))


class Settings(BaseSettings):
    """The service's configuration; field aliases are the environment variable names."""

    model_config = SettingsConfigDict(extra="ignore", frozen=True)

    mode: Mode = Field("mock", validation_alias=AliasChoices("AI_MODE"))
    llm_provider: LLMProviderName = Field("mock", validation_alias=AliasChoices("AI_LLM_PROVIDER"))
    embed_provider: EmbedProviderName = Field("hash", validation_alias=AliasChoices("AI_EMBED_PROVIDER"))
    # The kb_chunks.embedding column's dimension is fixed by migration; the startup check compares.
    embed_dim: PositiveInt = Field(384, validation_alias=AliasChoices("AI_EMBED_DIM"))
    llm_model: str = Field("claude-opus-5-5", validation_alias=AliasChoices("AI_LLM_MODEL"))
    embed_model: str | None = Field(None, validation_alias=AliasChoices("AI_EMBED_MODEL"))
    openai_base_url: str | None = Field(None, validation_alias=AliasChoices("AI_OPENAI_BASE_URL"))
    openai_api_key: SecretStr | None = Field(None, validation_alias=AliasChoices("AI_OPENAI_API_KEY"))
    db_url: SecretStr | None = Field(None, validation_alias=AliasChoices("AI_DB_URL"))
    flowforge_url: str = Field("http://flowforge-api:8080", validation_alias=AliasChoices("AI_FLOWFORGE_URL"))
    flowforge_token: SecretStr | None = Field(None, validation_alias=AliasChoices("AI_FLOWFORGE_TOKEN"))
    # The CA that signed FlowForge's certificate when AI_FLOWFORGE_URL is https (09.01). Unset: the
    # system roots.
    flowforge_ca: Path | None = Field(None, validation_alias=AliasChoices("AI_FLOWFORGE_CA"))
    prom_url: str | None = Field(None, validation_alias=AliasChoices("AI_PROM_URL"))
    # The knowledge-base corpus directory (kb/) that POST /ai/v1/knowledge/ingest reads. Unset: only
    # inline documents can be ingested (task 06.03).
    kb_path: Path | None = Field(None, validation_alias=AliasChoices("AI_KB_PATH"))
    # The key FlowForge's AI_INVESTIGATION handler presents (its FF_AI_TOKEN). Unset: every
    # authenticated route answers 401 (fail closed).
    service_key: SecretStr | None = Field(None, validation_alias=AliasChoices("FF_AI_SERVICE_KEY"))
    max_tokens: PositiveInt = Field(4096, validation_alias=AliasChoices("AI_MAX_TOKENS"))
    max_tool_calls: PositiveInt = Field(12, validation_alias=AliasChoices("AI_MAX_TOOL_CALLS"))
    timeout_s: PositiveFloat = Field(60.0, validation_alias=AliasChoices("AI_TIMEOUT_S"))
    log_level: Literal["debug", "info", "warning", "error"] = Field(
        "info", validation_alias=AliasChoices("AI_LOG_LEVEL")
    )

    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        return (init_settings,)  # only what load() passes: no implicit environment

    @model_validator(mode="after")
    def _consistent(self) -> Self:
        if self.mode == "mock" and (self.llm_provider != "mock" or self.embed_provider != "hash"):
            raise ValueError("AI_MODE=mock uses the mock providers only; set AI_MODE=live for a live provider")
        if self.mode == "live" and self.llm_provider == "openai_compat" and not self.openai_base_url:
            raise ValueError("AI_LLM_PROVIDER=openai_compat needs AI_OPENAI_BASE_URL")
        if self.embed_provider == "openai" and not (self.openai_base_url and self.embed_model):
            raise ValueError("AI_EMBED_PROVIDER=openai needs AI_OPENAI_BASE_URL and AI_EMBED_MODEL")
        if self.flowforge_ca is not None and not self.flowforge_ca.is_file():
            raise ValueError(f"AI_FLOWFORGE_CA: {self.flowforge_ca} is not a readable file")
        return self

    @classmethod
    def load(cls, env: Mapping[str, str]) -> "Settings":
        """Validates env; any problem is a ConfigError naming the variables."""
        names = {a for f in cls.model_fields.values() for a in _aliases(f.validation_alias)}
        values = {k: v for k, v in env.items() if k in names}
        values.update(_secret_files(env))
        try:
            return cls.model_validate(values)
        except ValidationError as e:
            problems = "; ".join(
                f"{'.'.join(str(p) for p in err['loc']) or 'settings'}: {err['msg']}" for err in e.errors()
            )
            raise ConfigError(f"invalid AI service configuration: {problems}") from None

    def redacted(self) -> dict[str, str]:
        """Every setting by variable name, secrets masked: what the startup log prints."""
        out: dict[str, str] = {}
        for name, field in type(self).model_fields.items():
            value = getattr(self, name)
            shown = "***" if isinstance(value, SecretStr) else ("" if value is None else str(value))
            out[next(iter(_aliases(field.validation_alias)), name)] = shown
        return out


def _secret_files(env: Mapping[str, str]) -> dict[str, str]:
    """Task 09.01: each secret setting X may come from the file named by X_FILE (Docker and
    Kubernetes secrets), trailing newlines trimmed. Errors name the variable, never the content."""
    out: dict[str, str] = {}
    for field in Settings.model_fields.values():
        if SecretStr not in getattr(field.annotation, "__args__", (field.annotation,)):
            continue
        for name in _aliases(field.validation_alias):
            path = env.get(name + "_FILE")
            if not path:
                continue
            if env.get(name):  # an empty X counts as unset, as in the Go loader
                raise ConfigError(f"invalid AI service configuration: set either {name} or {name}_FILE, not both")
            try:
                out[name] = Path(path).read_text().rstrip("\r\n")
            except OSError as e:
                raise ConfigError(f"invalid AI service configuration: cannot read {name}_FILE: {e.strerror}") from None
    return out


def _aliases(alias: object) -> list[str]:
    return [str(c) for c in alias.choices] if isinstance(alias, AliasChoices) else []
