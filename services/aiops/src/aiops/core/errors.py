"""The service's exception hierarchy (00C §14): every error it raises derives from AiopsError."""


class AiopsError(Exception):
    """Base of every error the service raises."""


class ConfigError(AiopsError):
    """The configuration is invalid; the service does not start."""


class ProviderError(AiopsError):
    """An LLM or embedding provider failed.

    retryable says whether the same call may succeed later (rate limit, timeout, server or
    connection error); a bad request, an authentication failure or a refusal will not.
    """

    def __init__(self, message: str, *, provider: str, retryable: bool) -> None:
        super().__init__(message)
        self.provider = provider
        self.retryable = retryable


class DimensionMismatchError(AiopsError):
    """The embedding provider's dimension differs from the kb_chunks.embedding column's.

    Changing the dimension needs a new migration and a reindex (docs/architecture/ai-service.md).
    """


class NotFoundError(AiopsError):
    """A requested record does not exist."""


class InvalidDocumentError(AiopsError):
    """A knowledge-base document, path or sources manifest is invalid; the message names the file."""
