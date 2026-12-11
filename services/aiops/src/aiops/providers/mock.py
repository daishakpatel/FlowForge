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
        parsed = grounded(messages[-1].content if messages else "", (schema or {}).get("title"))
        if parsed is not None:
            return LLMResponse(text=json.dumps(parsed), parsed=parsed, model="mock")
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


# A live investigation's prompts hold run-specific ids, so no recorded fixture can match them. For
# the two answers a completed report needs, MockLLM falls back to one built from the prompt's own
# evidence (task 06.07): a fact per failed task of the run, citing the run's evidence (it is what
# shows the task failed), and a retry_task for each task such a fact names. It reads the prompts'
# layout (prompts/analyze.md, recommend.md), the way a model reads them, and cites only refs the
# prompt lists, so the graph validates it like any answer.
_REF_LINE = re.compile(r"^[a-z_]+:\S+$")
_FLAT_OBJECT = re.compile(r"\{[^{}]*\}")
_TASK_ID = re.compile(r"\btask_[0-7][0-9A-HJKMNP-TV-Z]{25}\b")
_FAILED = frozenset({"FAILED", "TIMED_OUT"})
_MAX_TASKS = 20  # a hypothesis cites at most 20 facts (graph/validate.py)
_MAX_PROPOSALS = 3  # prompts/recommend.md: at most three


def grounded(prompt: str, schema_title: str | None) -> dict[str, Any] | None:
    """An answer to an analysis or recommendations prompt from its evidence; None for any other."""
    if schema_title == "Analysis":
        return _analysis(prompt)
    if schema_title == "Recommendations":
        return _recommendations(prompt)
    return None


def _flat_objects(text: str) -> list[dict[str, Any]]:
    out = []
    for m in _FLAT_OBJECT.finditer(text):
        try:
            obj = json.loads(m.group())
        except ValueError:
            continue
        if isinstance(obj, dict):
            out.append(obj)
    return out


def _analysis(prompt: str) -> dict[str, Any]:
    head, _, evidence = prompt.partition("\nThe evidence, as each tool returned it:")
    refs = [line.strip() for line in head.partition("Collected evidence refs")[2].splitlines()[1:]]
    run_ref = next((r for r in refs if _REF_LINE.match(r) and r.startswith("run:")), None)
    failed = {
        str(t["id"]): f"Task {t.get('task_key', t['id'])} ({t['id']}) ended {t['status']}."
        for t in _flat_objects(evidence)
        if t.get("status") in _FAILED and str(t.get("evidence_ref", "")).startswith("task:") and t.get("id")
    }
    failed = dict(list(failed.items())[:_MAX_TASKS])
    if run_ref is None or not failed:
        return {
            "summary": "Mock analysis: the evidence shows no failed task of a run.",
            "observed_facts": [],
            "hypotheses": [],
            "sufficient": False,
            "missing": ["a failed task of the run (the mock model analyses failed tasks only)"],
        }
    facts = [{"id": "F1", "statement": "The run's tasks were read.", "source": "flowforge", "evidence_ref": run_ref}]
    facts += [
        {"id": f"F{n}", "statement": statement, "source": "flowforge", "evidence_ref": run_ref}
        for n, statement in enumerate(failed.values(), 2)
    ]
    return {
        "summary": f"Mock analysis: {' '.join(failed.values())}",
        "observed_facts": facts,
        "hypotheses": [
            {
                "statement": "The failed task(s) did not complete; the mock model does not diagnose why.",
                "confidence": 0.5,
                "supporting_fact_ids": [f["id"] for f in facts[1:]],
            }
        ],
        "sufficient": True,
        "missing": [],
    }


def _recommendations(prompt: str) -> dict[str, Any]:
    proposals: dict[str, dict[str, Any]] = {}
    for fact in _flat_objects(prompt):
        ref, statement = fact.get("evidence_ref"), str(fact.get("statement", ""))
        for task in _TASK_ID.findall(statement):
            if isinstance(ref, str) and "ended" in statement:
                proposals.setdefault(
                    task,
                    {
                        "action_type": "retry_task",
                        "params": {"task_id": task},
                        "risk": "low",
                        "requires_approval": True,
                        "rationale": "Mock recommendation: retry the failed task once its cause is fixed.",
                        "evidence_refs": [ref],
                    },
                )
    return {"proposals": list(proposals.values())[:_MAX_PROPOSALS]}
