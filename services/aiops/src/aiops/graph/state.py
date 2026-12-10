"""The investigation graph's state (task 06.05).

One InvestigationState flows through the nodes; each node returns the keys it changes. Lists are
replaced, not appended to by a reducer: the graph is sequential, so there is no concurrent write.
Evidence keeps every tool call and its ToolResult, failures included, in call order; a ToolResult
is what the model may see (ToolResult.to_prompt) and what facts cite (evidence_refs).
"""

from dataclasses import dataclass, field
from typing import Any, Literal, TypedDict

from aiops.graph.validate import FactDraft, HypothesisDraft, ProposalDraft
from aiops.tools.tools import ToolResult

Outcome = Literal["completed", "insufficient_evidence", "failed"]


@dataclass(frozen=True)
class Gathered:
    """One tool call: its arguments and result."""

    tool: str
    args: dict[str, Any]
    result: ToolResult


@dataclass
class Plan:
    """What to look at, from the request and from what was found so far."""

    workers: bool = False
    stream: bool = False
    db: bool = False
    workflow_name: str | None = None
    failed_tasks: list[str] = field(default_factory=list)
    failed_attempts: list[str] = field(default_factory=list)
    worker_ids: list[str] = field(default_factory=list)
    error_codes: list[str] = field(default_factory=list)
    log_tail: int = 100


class InvestigationState(TypedDict, total=False):
    """The state of one investigation run (the task's request … report, plus bookkeeping)."""

    investigation_id: str
    request: dict[str, Any]
    run_id: str | None
    task_id: str | None
    plan: Plan
    evidence: list[Gathered]
    retrieved_docs: list[dict[str, Any]]
    summary: str
    facts: list[FactDraft]
    hypotheses: list[HypothesisDraft]
    recommendations: list[ProposalDraft]
    sufficient: bool
    missing: list[str]
    retries: int
    budget: dict[str, int]
    errors: list[str]
    limitations: list[str]
    tokens: int
    next_step: str
    outcome: Outcome | None
    report: dict[str, Any] | None


def collected_refs(evidence: list[Gathered]) -> list[str]:
    """Every evidence ref the tools returned, in order, once each."""
    refs: dict[str, None] = {}
    for g in evidence:
        if g.result.ok:
            refs.update(dict.fromkeys(g.result.evidence_refs))
    return list(refs)
