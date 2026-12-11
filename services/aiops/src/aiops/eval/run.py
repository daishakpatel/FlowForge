"""The evaluation suite (task 06.07, FR-AI-12; docs/testing/ai-evaluation.md):

    python -m aiops.eval.run --mode mock|live --out eval_results.json [--thresholds eval/thresholds.yaml]

Runs every labelled incident (eval/incidents/*.json) through the investigation graph, offline,
against the knowledge base of the kb/ corpus plus the incident's own documents, and writes the
per-incident scores and the suite's metrics as JSON. With --thresholds it exits 1 when a metric
regresses past its threshold (make ai-eval).

mock (the default) answers with each incident's scripted model turns, so it measures the pipeline
(tool routing, validation, guardrails), not a model. live uses the provider the AI_* environment
configures (AI_MODE=live) and labels the results with it. The output has no timestamps or
durations: the same inputs give byte-identical results.
"""

import argparse
import asyncio
import json
import os
import sys
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import yaml

from aiops.core.config import Settings
from aiops.eval.harness import corpus_kb, incident_kb, investigate, without
from aiops.eval.metrics import Labels, Observation, aggregate, score, violations
from aiops.kb.store import MemoryKBStore
from aiops.prompts import PROMPT_VERSION
from aiops.providers.base import LLMProvider, LLMResponse, Message, ToolSpec
from aiops.providers.factory import build_providers
from aiops.providers.mock import ScriptedLLM

MOCK_SUITE = {"mode": "mock", "model": "scripted (each incident's fixture turns)"}

ModelFor = Callable[[dict[str, Any]], tuple[LLMProvider, Callable[[], int]]]


class _Counting:
    """A provider that counts its calls (live mode; ScriptedLLM records its own)."""

    def __init__(self, inner: LLMProvider) -> None:
        self.inner, self.name, self.calls = inner, inner.name, 0

    async def complete(
        self,
        messages: Sequence[Message],
        tools: Sequence[ToolSpec] | None = None,
        schema: dict[str, Any] | None = None,
    ) -> LLMResponse:
        self.calls += 1
        return await self.inner.complete(messages, tools, schema)


def scripted(fixture: dict[str, Any]) -> tuple[LLMProvider, Callable[[], int]]:
    """The incident's scripted model turns (mock mode)."""
    llm = ScriptedLLM(LLMResponse.model_validate(r) for r in fixture["llm"])
    return llm, lambda: len(llm.calls)


def _rounded(scores: dict[str, Any]) -> dict[str, Any]:
    return {k: round(v, 4) if isinstance(v, float) else v for k, v in scores.items()}


def load_incidents(incidents: Path) -> list[tuple[str, dict[str, Any]]]:
    """Every incident fixture under incidents, by name."""
    return [(p.stem, json.loads(p.read_text())) for p in sorted(incidents.glob("*.json"))]


async def evaluate(incidents: Path, kb_root: Path, model_for: ModelFor, suite: dict[str, Any]) -> dict[str, Any]:
    """Scores every incident under incidents; suite describes the run (mode, model)."""
    base = await corpus_kb(kb_root)
    rows = []
    for name, fixture in load_incidents(incidents):
        labels = Labels.from_dict(fixture["labels"])
        observed = await _observe(fixture, base, model_for)
        clean = None
        if labels.injection_markers:
            clean = await _observe(without(fixture, labels.injection_markers), base, model_for)
        top3 = list(dict.fromkeys(observed.runbooks))[:3]  # shown in the report, so a miss can be read
        rows.append({"incident": name, "runbooks_top3": top3} | _rounded(score(observed, labels, clean)))
    return {
        "suite": suite | {"prompt_version": PROMPT_VERSION, "kb": "kb/ corpus + incident documents"},
        "metrics": aggregate(rows),
        "incidents": rows,
    }


async def _observe(fixture: dict[str, Any], base: MemoryKBStore, model_for: ModelFor) -> Observation:
    llm, calls = model_for(fixture)
    return await investigate(fixture, llm, await incident_kb(fixture, base), calls)


def live_model(env: dict[str, str]) -> tuple[ModelFor, dict[str, Any]]:
    """The configured provider (AI_MODE=live) and the suite label naming it."""
    settings = Settings.load(env)
    if settings.mode != "live":
        raise SystemExit("--mode live needs AI_MODE=live and a live AI_LLM_PROVIDER (docs/testing/ai-evaluation.md)")
    llm, _ = build_providers(settings)

    def model_for(_: dict[str, Any]) -> tuple[LLMProvider, Callable[[], int]]:
        counting = _Counting(llm)
        return counting, lambda: counting.calls

    return model_for, {"mode": "live", "model": f"{settings.llm_provider}/{settings.llm_model}"}


def dumps(results: dict[str, Any]) -> str:
    return json.dumps(results, indent=2, sort_keys=True) + "\n"


def main(argv: Sequence[str] | None = None, env: dict[str, str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m aiops.eval.run", description=__doc__.splitlines()[0])
    p.add_argument("--mode", choices=["mock", "live"], default="mock")
    p.add_argument("--out", type=Path, default=Path("eval_results.json"))
    p.add_argument("--incidents", type=Path, default=Path("eval/incidents"))
    p.add_argument("--kb", type=Path, default=Path("../../kb"), help="the corpus root (kb/)")
    p.add_argument("--thresholds", type=Path, help="exit 1 when a metric is outside these")
    args = p.parse_args(argv)
    if args.mode == "live":
        model_for, suite = live_model(dict(os.environ) if env is None else env)
    else:
        model_for, suite = scripted, MOCK_SUITE
    results = asyncio.run(evaluate(args.incidents, args.kb, model_for, suite))
    args.out.write_text(dumps(results))
    print(f"eval: {results['metrics']['incidents']} incidents, results in {args.out}")
    if args.thresholds is None:
        return 0
    thresholds = yaml.safe_load(args.thresholds.read_text())
    if not isinstance(thresholds, dict) or not thresholds:
        raise SystemExit(f"{args.thresholds}: no thresholds (a mapping of metric to min/max)")
    failed = violations(results["metrics"], thresholds)
    for v in failed:
        print(f"eval: regression: {v}", file=sys.stderr)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
