"""Secret scrubbing on the AI side (task 06.04): defence in depth behind FlowForge's own redaction
(06.02), applied to every tool result before it reaches a prompt or a stored step.

The patterns target secret shapes, not entropy, so ids, evidence refs and cursors (ULIDs and the
like) pass through unchanged: a cursor or ref the redactor mangled could no longer be followed.
"""

import re
from typing import Any

_MASK = "***"
_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"-----BEGIN [A-Z ]*PRIVATE KEY-----.*?-----END [A-Z ]*PRIVATE KEY-----", re.S), _MASK),
    # FlowForge API keys: ff_<key id>_<secret> (02.05).
    (re.compile(r"\bff_[A-Za-z0-9]+_[A-Za-z0-9_-]{16,}"), "ff_" + _MASK),
    (re.compile(r"\beyJ[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}\.[A-Za-z0-9_-]{4,}"), _MASK),  # JWT
    (re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}"), r"\1 " + _MASK),
    (re.compile(r"\bsk-[A-Za-z0-9_-]{16,}"), "sk-" + _MASK),  # Anthropic and OpenAI style keys
    (re.compile(r"\b(AKIA|ASIA)[0-9A-Z]{16}\b"), _MASK),  # AWS access key ids
    # Credentials in a URL: scheme://user:password@host.
    (re.compile(r"(?i)\b([a-z][a-z0-9+.-]*://[^\s:/@]+:)[^\s@/]+@"), r"\1" + _MASK + "@"),
    # key=value, key: value and "key": "value" for secret-sounding keys.
    (
        re.compile(
            r"(?i)\b((?:password|passwd|pwd|secret|client_secret|api[_-]?key|access[_-]?key|auth[_-]?token|token)"
            r"\"?\s*[=:]\s*\"?)[^\s\"',;&}]+"
        ),
        r"\1" + _MASK,
    ),
    # Environment variables, NAME_PASSWORD=value (upper case only, so fencing_token=42 is left alone).
    (
        re.compile(
            r"\b([A-Z][A-Z0-9_]*_(?:PASSWORD|PASSWD|SECRET|TOKEN|API_KEY|ACCESS_KEY|PRIVATE_KEY)\s*=\s*)[^\s\"',;&}]+"
        ),
        r"\1" + _MASK,
    ),
)


def scrub(text: str) -> str:
    """text with every secret-shaped substring replaced by ***."""
    for pattern, replacement in _PATTERNS:
        text = pattern.sub(replacement, text)
    return text


_SECRET_KEY = re.compile(
    r"(?i)(?:[a-z0-9]+[_-])*(?:password|passwd|pwd|secret|api[_-]?key|access[_-]?key|private[_-]?key)"
    r"|(?:auth[_-]?)?token"
)
"""Dict keys whose whole value is masked; a bare "token" only, so fencing_token stays."""


def scrub_value(value: Any) -> Any:
    """value with scrub applied to every string inside it, and the whole value of a secret-named
    key (password, client_secret, api_key, token, …) masked. Keys themselves are left alone."""
    if isinstance(value, str):
        return scrub(value)
    if isinstance(value, dict):
        return {
            k: _MASK if isinstance(k, str) and _SECRET_KEY.fullmatch(k) else scrub_value(v) for k, v in value.items()
        }
    if isinstance(value, list | tuple):
        return [scrub_value(v) for v in value]
    return value
