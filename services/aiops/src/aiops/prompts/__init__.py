"""The investigation prompts (task 06.05): versioned markdown files rendered with string.Template.

PROMPT_VERSION is stored on every investigation result. It is the declared PROMPT_SET_VERSION plus
a hash of the files, so any edit changes it even if the number is not bumped; bump the number for
a deliberate change of behaviour (and re-run the eval, 06.07).
"""

import hashlib
from pathlib import Path
from string import Template

PROMPT_SET_VERSION = 1
NAMES = ("system", "analyze", "recommend", "repair")
_DIR = Path(__file__).parent


def _load() -> dict[str, str]:
    return {n: (_DIR / f"{n}.md").read_text(encoding="utf-8") for n in NAMES}


TEXTS = _load()
PROMPT_VERSION = (
    f"v{PROMPT_SET_VERSION}-" + hashlib.sha256("\0".join(TEXTS[n] for n in NAMES).encode()).hexdigest()[:10]
)


def render(name: str, **values: str) -> str:
    """Prompt name with its $placeholders filled; a missing value is a KeyError."""
    return Template(TEXTS[name]).substitute(values)
