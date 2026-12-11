"""The investigation result (task 06.05; 00E §10, FR-AI-07): the report the graph emits.

Facts, hypotheses and proposals are kept apart, and each is tied to what supports it:

- every observed fact cites a piece of collected evidence (evidence_ref ∈ evidence[].ref_id);
- every hypothesis names the facts that support it (supporting_fact_ids ⊆ observed_facts[].id);
- every proposal is one of the allowed action types, requires approval, and cites evidence.

The models enforce these, and services/aiops/schemas/investigation_result.schema.json is their
JSON Schema (`make ai-schema` regenerates it; a test fails on drift). Names follow 00E §10
(`proposals`, `citations`); the task file's extra fields are optional, so a 06.01 result still
validates.

    python -m aiops.graph.schema > schemas/investigation_result.schema.json
"""

import json
import sys
from datetime import datetime
from typing import Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, model_validator

SCHEMA_FILE = "schemas/investigation_result.schema.json"
"""The published JSON Schema, relative to services/aiops."""

ActionType = Literal["retry_task", "replay_range", "manual_check", "scale_workers", "none"]
"""What a proposal may ask for. Only FlowForge executes, and only after approval (FR-AI-10)."""
MUTATING_ACTIONS: frozenset[str] = frozenset({"retry_task", "replay_range", "scale_workers"})
Risk = Literal["low", "medium", "high"]
ResultStatus = Literal["completed", "insufficient_evidence", "failed"]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class Evidence(_Strict):
    """A piece of evidence a tool returned: its ref, the call that produced it, and a hash of
    what it returned (so a report can be checked against the data later)."""

    ref_id: str
    tool: str
    params: dict[str, Any] = Field(default_factory=dict)
    retrieved_at: datetime
    excerpt_hash: str


class ObservedFact(_Strict):
    """Something the evidence shows. id (F1, F2, …) is what hypotheses cite."""

    id: str | None = Field(None, max_length=16)
    statement: str
    source: str
    evidence_ref: str


class Hypothesis(_Strict):
    """A possible explanation, never a fact: confidence in [0, 1] and the facts behind it."""

    statement: str
    confidence: float = Field(ge=0, le=1)
    supporting_fact_ids: list[str] = Field(default_factory=list)
    contradicting: list[str] = Field(default_factory=list)


class Proposal(_Strict):
    """A proposed action. FlowForge requires approval for every write-capable action whatever
    this says (00E §10); here requires_approval can only be true."""

    action_type: ActionType
    params: dict[str, Any] = Field(default_factory=dict)
    risk: Risk
    rationale: str
    requires_approval: Literal[True] = True
    evidence_refs: list[str] = Field(default_factory=list)


class Citation(_Strict):
    """A knowledge-base document the report drew on."""

    doc_id: str
    section: str = ""


class InsufficientEvidence(_Strict):
    """What the investigation could not establish (FR-AI-08)."""

    missing: list[str] = Field(default_factory=list)


class Usage(_Strict):
    tool_calls: int = 0
    tokens: int = 0
    duration_ms: int = 0


class InvestigationResult(_Strict):
    """An investigation's outcome (00E §10, FR-AI-07)."""

    status: ResultStatus
    summary: str = ""
    observed_facts: list[ObservedFact] = Field(default_factory=list)
    hypotheses: list[Hypothesis] = Field(default_factory=list)
    proposals: list[Proposal] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)
    citations: list[Citation] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)
    insufficient_evidence: InsufficientEvidence | None = None
    usage: Usage | None = None
    prompt_version: str | None = None
    mode: Literal["mock", "live"] | None = None
    """The AI service's AI_MODE when it stored the result (07.03: the dashboard's badge)."""

    @model_validator(mode="after")
    def _claims_cite_what_exists(self) -> Self:
        refs = {e.ref_id for e in self.evidence}
        missing = [f.evidence_ref for f in self.observed_facts if f.evidence_ref not in refs]
        missing += [r for p in self.proposals for r in p.evidence_refs if r not in refs]
        if missing:
            raise ValueError(f"claims cite unknown evidence: {missing}")
        fact_ids = {f.id for f in self.observed_facts if f.id}
        unknown = [i for h in self.hypotheses for i in h.supporting_fact_ids if i not in fact_ids]
        if unknown:
            raise ValueError(f"hypotheses cite unknown facts: {unknown}")
        return self


def result_schema() -> dict[str, Any]:
    """The JSON Schema of InvestigationResult (published at SCHEMA_FILE)."""
    return InvestigationResult.model_json_schema()


if __name__ == "__main__":
    sys.stdout.write(json.dumps(result_schema(), indent=2, sort_keys=True) + "\n")
