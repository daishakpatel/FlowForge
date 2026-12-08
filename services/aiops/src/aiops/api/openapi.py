"""Exports the API's OpenAPI document to api/openapi/aiops.v1.json (task 06.01), or checks it has not
drifted: python -m aiops.api.openapi [--check]   (make ai-openapi / ai-openapi-check)."""

import json
import sys
from pathlib import Path

from fastapi import FastAPI

from aiops.api.app import create_app
from aiops.core.config import Settings
from aiops.db.store import MemoryInvestigationStore

OPENAPI_FILE = "api/openapi/aiops.v1.json"  # relative to the repository root
_ROOT = Path(__file__).resolve().parents[5]


def render(app: FastAPI) -> str:
    """The app's OpenAPI document as stable, indented JSON."""
    return json.dumps(app.openapi(), indent=2, sort_keys=True) + "\n"


def main(argv: list[str]) -> int:
    doc = render(create_app(Settings.load({}), store=MemoryInvestigationStore()))
    path = _ROOT / OPENAPI_FILE
    if "--check" in argv:
        if not path.is_file() or path.read_text() != doc:
            print(f"{OPENAPI_FILE} is out of date: run make ai-openapi", file=sys.stderr)
            return 1
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(doc)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
