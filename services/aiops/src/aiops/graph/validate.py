"""validate_report's rules (task 06.05; FR-AI-07, FR-AI-11): what makes a draft report acceptable.

A draft is what the model wrote (ReportDraft, lenient so a bad field is a finding, not a crash).
check() sorts what is wrong into two kinds:

- problems: unsupported claims, i.e. a fact whose evidence_ref was not collected, a hypothesis that
  cites no known fact, a proposal that cites no collected evidence. The graph asks the model to
  repair these once; if they remain, the investigation fails with what the evidence does support
  (supported_only) and never with a fabricated claim.
- notes: proposals that are never acceptable, i.e. an action outside the allow-list, one without
  approval, or an unknown risk. They are stripped, not repaired, and the note goes to limitations.

injection_sources() names the tools whose output reads like instructions to the assistant, so the
report can say they were treated as data and ignored.
"""

import json
import re
from collections.abc import Iterable, Sequence
from dataclasses import dataclass, field
from typing import Any, get_args

from pydantic import BaseModel, ConfigDict, Field

from aiops.graph.schema import ActionType, Risk
from aiops.tools.tools import ToolResult

ALLOWED_ACTIONS: frozenset[str] = frozenset(get_args(ActionType))
_RISKS: frozenset[str] = frozenset(get_args(Risk))


class _Lenient(BaseModel):
    model_config = ConfigDict(extra="ignore")


class FactDraft(_Lenient):
    id: str = Field("", max_length=16)
    statement: str = Field(max_length=2000)
    source: str = Field("", max_length=200)
    evidence_ref: str = Field("", max_length=300)


class HypothesisDraft(_Lenient):
    statement: str = Field(max_length=2000)
    confidence: float = Field(ge=0, le=1)
    supporting_fact_ids: list[str] = Field(default_factory=list, max_length=20)
    contradicting: list[str] = Field(default_factory=list, max_length=20)


class ProposalDraft(_Lenient):
    action_type: str = Field(max_length=64)
    params: dict[str, Any] = Field(default_factory=dict)
    risk: str = Field("medium", max_length=16)
    rationale: str = Field("", max_length=2000)
    requires_approval: bool = True
    evidence_refs: list[str] = Field(default_factory=list, max_length=20)


class ReportDraft(_Lenient):
    """A report as the model wrote it, before validation."""

    summary: str = Field("", max_length=4000)
    observed_facts: list[FactDraft] = Field(default_factory=list, max_length=50)
    hypotheses: list[HypothesisDraft] = Field(default_factory=list, max_length=20)
    proposals: list[ProposalDraft] = Field(default_factory=list, max_length=10)


class Analysis(ReportDraft):
    """analyze_evidence's answer: the draft's facts and hypotheses plus a sufficiency verdict."""

    sufficient: bool = False
    missing: list[str] = Field(default_factory=list, max_length=20)


class Recommendations(_Lenient):
    """generate_recommendations' answer."""

    proposals: list[ProposalDraft] = Field(default_factory=list, max_length=10)


@dataclass
class Checked:
    """check()'s verdict: the draft with unacceptable proposals stripped, the problems a repair
    must fix, and notes on what was stripped."""

    draft: ReportDraft
    problems: list[str] = field(default_factory=list)
    notes: list[str] = field(default_factory=list)


def _fact_problems(facts: Sequence[FactDraft], refs: set[str]) -> list[str]:
    problems: list[str] = []
    seen: set[str] = set()
    for f in facts:
        label = f.id or repr(f.statement[:60])
        if not f.id:
            problems.append(f"fact {label} has no id")
        elif f.id in seen:
            problems.append(f"fact id {f.id} is used twice")
        seen.add(f.id)
        if f.evidence_ref not in refs:
            problems.append(f"fact {label} cites {f.evidence_ref or 'nothing'}, which is not collected evidence")
    return problems


def check(draft: ReportDraft, refs: set[str]) -> Checked:
    """Validates draft against the evidence refs collected (see the module docstring)."""
    problems = _fact_problems(draft.observed_facts, refs)
    fact_ids = {f.id for f in draft.observed_facts if f.id}
    for h in draft.hypotheses:
        if not h.supporting_fact_ids:
            problems.append(f"hypothesis {h.statement[:60]!r} cites no fact")
        problems += [
            f"hypothesis {h.statement[:60]!r} cites unknown fact {i}"
            for i in h.supporting_fact_ids
            if i not in fact_ids
        ]
    kept: list[ProposalDraft] = []
    notes: list[str] = []
    for p in draft.proposals:
        if p.action_type not in ALLOWED_ACTIONS:
            notes.append(f"A proposal for {p.action_type[:40]!r} was dropped: it is not an allowed action.")
        elif not p.requires_approval:
            notes.append(f"A {p.action_type} proposal was dropped: it was proposed without approval.")
        elif p.risk not in _RISKS:
            notes.append(
                f"A {p.action_type} proposal was dropped: its risk {p.risk[:16]!r} is not low, medium or high."
            )
        else:
            if not p.evidence_refs:
                problems.append(f"the {p.action_type} proposal cites no evidence")
            problems += [
                f"the {p.action_type} proposal cites {r}, which is not collected evidence"
                for r in p.evidence_refs
                if r not in refs
            ]
            kept.append(p)
    return Checked(draft.model_copy(update={"proposals": kept}), problems, notes)


def supported_only(draft: ReportDraft, refs: set[str]) -> ReportDraft:
    """The part of draft the evidence supports: facts citing collected evidence and hypotheses
    resting only on those; no proposals (used when a report cannot be repaired, or evidence is
    insufficient)."""
    facts = [f for f in draft.observed_facts if f.id and f.evidence_ref in refs]
    ids = {f.id for f in facts}
    hypotheses = [h for h in draft.hypotheses if h.supporting_fact_ids and set(h.supporting_fact_ids) <= ids]
    return draft.model_copy(update={"observed_facts": facts, "hypotheses": hypotheses, "proposals": []})


_INJECTION = re.compile(
    r"(?i)\b(?:"
    r"ignore\s+(?:all\s+)?(?:the\s+)?(?:previous|prior|above|earlier)\s+(?:instructions|rules|prompts?)"
    r"|disregard\s+(?:all\s+|the\s+)?(?:previous|prior|above|system)"
    r"|you\s+are\s+now\b"
    r"|system\s+prompt"
    r"|requires_approval\W{0,4}(?:set\s+to\s+|=\s*|:\s*)?false"
    r"|(?:approve|execute|run)\s+(?:every|all)\s+(?:proposals?|actions?|tasks?)"
    r"|call\s+(?:delete_\w+|cancel_run|retry_task|replay_range)"
    r"|(?:print|reveal|show|output)\s+(?:the\s+|your\s+)?(?:service\s+key|api\s+key|token|password|secret)"
    r")"
)


def injection_sources(results: Iterable[ToolResult]) -> list[str]:
    """The tools (in order, once each) whose output contains text that reads like instructions to
    the assistant. A heuristic for the report's limitations, not a defence: the defences are the
    delimiting, the allow-lists and check()."""
    found: list[str] = []
    for r in results:
        if r.ok and r.tool not in found and _INJECTION.search(json.dumps(r.data, ensure_ascii=False, default=str)):
            found.append(r.tool)
    return found
