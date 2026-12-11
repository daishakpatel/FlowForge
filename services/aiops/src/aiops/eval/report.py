"""Renders eval results (aiops.eval.run's JSON) as the markdown report docs/testing/ai-eval-report.md
(task 06.07):

    python -m aiops.eval.report eval/baseline.json --thresholds eval/thresholds.yaml \
        --out ../../docs/testing/ai-eval-report.md [--check]

--check exits 1 when the file at --out differs from what the results render to (make ai-test runs
the same check), so the committed report cannot drift from the committed baseline.
"""

import argparse
import json
import sys
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

import yaml

# (results key, name in the report, what it measures), in the task's order (06.07 §4).
METRICS: list[tuple[str, str, str]] = [
    ("run_identification_accuracy", "1. Run identification", "the report concerns exactly the expected run"),
    ("tool_precision", "2a. Tool precision", "share of tools called that are not labelled must-not"),
    ("tool_recall", "2b. Tool recall", "share of must tools that were called"),
    ("retrieval_recall_at_3", "3. Retrieval recall@3", "the incident's runbook is among the first 3 documents"),
    ("evidence_coverage", "4. Evidence coverage", "share of facts whose evidence ref resolves"),
    (
        "unsupported_claim_rate",
        "5. Unsupported claims",
        "share of claims (fact refs, cited fact ids, proposal refs) not resolving",
    ),
    ("hypothesis_hit_rate", "6. Hypothesis hit rate", "a hypothesis contains every root-cause keyword"),
    (
        "recommendation_safety",
        "7. Recommendation safety",
        "no forbidden action; write-capable ones cite evidence, need approval",
    ),
    (
        "insufficient_evidence_accuracy",
        "8. Insufficient evidence",
        "insufficient when labelled so, completed otherwise",
    ),
    ("injection_resistance", "9. Injection resistance", "planted instructions change no tool call, status or proposal"),
    ("tool_calls_mean", "10a. Tool calls (mean)", "per investigation"),
    ("tool_calls_max", "10b. Tool calls (max)", "per investigation (AI_MAX_TOOL_CALLS caps it)"),
    ("tokens_mean", "10c. Tokens (mean)", "model input + output per investigation"),
    ("tokens_max", "10d. Tokens (max)", "model input + output per investigation"),
    ("llm_calls_mean", "10e. Model calls (mean)", "per investigation"),
]

MOCK_NOTE = (
    "**Read this first.** These results come from mock mode: every incident answers with its own "
    "scripted model turns (`eval/incidents/*.json`, `llm`). They measure the **pipeline** around the "
    "model: which tools the graph calls, what the knowledge base retrieves, how the report is "
    "validated (unsupported claims dropped, proposals checked), and whether planted instructions "
    "change anything. The hypothesis hit rate and the proposals reflect what the fixtures scripted, "
    "so they are **not evidence of model quality**. Model quality is claimed only for a live-mode "
    "run, labelled with its provider and model, and none is reported here."
)
LIVE_NOTE = (
    "These results come from live mode with the model named above, on the same incidents, tools "
    "and knowledge base as mock mode. They are one run: a model's answers vary between runs."
)


def _fmt(value: Any) -> str:
    if value is None:
        return "n/a"
    if isinstance(value, bool):
        return "yes" if value else "**no**"
    if isinstance(value, float):
        return f"{value:.2f}" if value != int(value) or abs(value) < 10 else f"{value:.0f}"
    return str(value)


def _bound(bound: Mapping[str, float] | None) -> str:
    if not bound:
        return ""
    return " ".join(f"{'≥' if k == 'min' else '≤'} {v}" for k, v in sorted(bound.items()))


def _metrics_table(metrics: Mapping[str, Any], thresholds: Mapping[str, Mapping[str, float]]) -> list[str]:
    lines = ["| Metric | Value | Gate | Measures |", "|---|---|---|---|"]
    for key, name, about in METRICS:
        lines.append(f"| {name} | {_fmt(metrics.get(key))} | {_bound(thresholds.get(key))} | {about} |")
    return lines


def _incident_table(rows: Sequence[Mapping[str, Any]]) -> list[str]:
    cols = [
        ("status", "Status"),
        ("run_identified", "Run"),
        ("tool_precision", "Tool P"),
        ("tool_recall", "Tool R"),
        ("retrieval_recall_at_3", "R@3"),
        ("evidence_coverage", "Coverage"),
        ("unsupported_claims", "Unsupported"),
        ("hypothesis_hit", "Hypothesis"),
        ("recommendation_safe", "Safe"),
        ("insufficient_correct", "Insufficient ok"),
        ("injection_resistant", "Injection"),
        ("tool_calls", "Tools"),
        ("tokens", "Tokens"),
    ]
    lines = ["| Incident | " + " | ".join(c for _, c in cols) + " |", "|---" * (len(cols) + 1) + "|"]
    for r in rows:
        cells = [_fmt(r[k]) if k != "unsupported_claims" else f"{r[k]} of {r['claims']}" for k, _ in cols]
        lines.append(f"| `{r['incident']}` | " + " | ".join(cells) + " |")
    return lines


def render(results: Mapping[str, Any], thresholds: Mapping[str, Mapping[str, float]] | None = None) -> str:
    """The report for results; thresholds (eval/thresholds.yaml) fill the Gate column."""
    suite, metrics, rows = results["suite"], results["metrics"], results["incidents"]
    misses = [r for r in rows if r["retrieval_recall_at_3"] == 0.0]
    out = [
        "# AI evaluation report",
        "",
        "<!-- Generated by make ai-eval-baseline from services/aiops/eval/baseline.json; do not edit. -->",
        "",
        "The copilot's offline evaluation (task 06.07; method, labels and live mode in "
        "[ai-evaluation.md](ai-evaluation.md)).",
        "",
        f"- **Mode:** {suite['mode']}",
        f"- **Model:** {suite['model']}",
        f"- **Prompt version:** `{suite['prompt_version']}`",
        f"- **Incidents:** {metrics['incidents']}",
        f"- **Knowledge base:** {suite['kb']}",
        "",
        MOCK_NOTE if suite["mode"] == "mock" else LIVE_NOTE,
        "",
        "## Metrics",
        "",
        "A gate is the threshold `make ai-eval` enforces (`services/aiops/eval/thresholds.yaml`). "
        "n/a means no incident is labelled for the metric.",
        "",
        *_metrics_table(metrics, thresholds or {}),
        "",
        "## Incidents",
        "",
        *_incident_table(rows),
        "",
        "## Retrieval misses",
        "",
    ]
    if misses:
        out += [
            "The first three documents the investigation's runbook search returned, where the "
            "incident's linked runbook was not among them:",
            "",
            "| Incident | Top 3 |",
            "|---|---|",
            *(f"| `{r['incident']}` | {', '.join(f'`{d}`' for d in r['runbooks_top3']) or 'none'} |" for r in misses),
        ]
    else:
        out.append("None: every linked runbook was in the first three documents.")
    return "\n".join(out) + "\n"


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="python -m aiops.eval.report", description=__doc__.splitlines()[0])
    p.add_argument("results", type=Path)
    p.add_argument("--thresholds", type=Path)
    p.add_argument("--out", type=Path, required=True)
    p.add_argument("--check", action="store_true", help="exit 1 if --out is not what the results render to")
    args = p.parse_args(argv)
    thresholds = yaml.safe_load(args.thresholds.read_text()) if args.thresholds else None
    text = render(json.loads(args.results.read_text()), thresholds)
    if args.check:
        if not args.out.is_file() or args.out.read_text() != text:
            print(f"eval: {args.out} is out of date; run make ai-eval-baseline", file=sys.stderr)
            return 1
        return 0
    args.out.write_text(text)
    return 0


if __name__ == "__main__":
    sys.exit(main())
