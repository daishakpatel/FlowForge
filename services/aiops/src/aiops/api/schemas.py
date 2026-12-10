"""The API's request and response schemas (00E §10, task 06.01).

InvestigationResult is the shape task 06.05 finalizes (with services/aiops/schemas/
investigation_result.schema.json); its invariant is already enforced here: every observed fact
cites a piece of evidence by ref_id.
"""

import json
from datetime import datetime
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator, model_validator

from aiops.db.store import InvestigationStatus
from aiops.kb.models import DocMeta, Hit

ID_PATTERN = r"^[A-Za-z0-9_-]{1,64}$"
MAX_CONTEXT_BYTES = 16 * 1024


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid")


class TimeRange(_Strict):
    model_config = ConfigDict(extra="forbid", populate_by_name=True)

    from_: datetime = Field(alias="from")
    to: datetime


class InvestigationRequest(_Strict):
    """POST /ai/v1/investigations. investigation_id makes it idempotent (FlowForge's handler
    derives it from run, task and question, FR-AI-09); without one the service generates it."""

    investigation_id: str | None = Field(None, pattern=ID_PATTERN)
    question: str = Field(min_length=1, max_length=4000)
    run_id: str | None = Field(None, max_length=64)
    task_id: str | None = Field(None, max_length=64)
    workflow_name: str | None = Field(None, max_length=128)
    time_range: TimeRange | None = None
    requested_by: str = Field(min_length=1, max_length=128)
    context: dict[str, Any] = Field(default_factory=dict)

    @field_validator("context")
    @classmethod
    def _bounded(cls, v: dict[str, Any]) -> dict[str, Any]:
        if len(json.dumps(v, default=str)) > MAX_CONTEXT_BYTES:
            raise ValueError(f"context is larger than {MAX_CONTEXT_BYTES} bytes")
        return v


class InvestigationAccepted(_Strict):
    investigation_id: str
    status: InvestigationStatus


class Evidence(_Strict):
    ref_id: str
    tool: str
    params: dict[str, Any] = Field(default_factory=dict)
    retrieved_at: datetime
    excerpt_hash: str


class ObservedFact(_Strict):
    statement: str
    source: str
    evidence_ref: str


class Hypothesis(_Strict):
    statement: str
    confidence: float = Field(ge=0, le=1)


class Proposal(_Strict):
    """A proposed action. FlowForge requires approval for every write-capable action whatever
    this says (00E §10)."""

    action_type: str
    params: dict[str, Any] = Field(default_factory=dict)
    risk: Literal["low", "medium", "high"]
    rationale: str
    requires_approval: bool = True


class Citation(_Strict):
    doc_id: str
    section: str = ""


class InvestigationResult(_Strict):
    """An investigation's outcome (00E §10)."""

    status: Literal["completed", "insufficient_evidence", "failed"]
    summary: str = ""
    observed_facts: list[ObservedFact] = Field(default_factory=list)
    hypotheses: list[Hypothesis] = Field(default_factory=list)
    proposals: list[Proposal] = Field(default_factory=list)
    limitations: list[str] = Field(default_factory=list)
    citations: list[Citation] = Field(default_factory=list)
    evidence: list[Evidence] = Field(default_factory=list)

    @model_validator(mode="after")
    def _facts_cite_evidence(self) -> Self:
        refs = {e.ref_id for e in self.evidence}
        missing = [f.evidence_ref for f in self.observed_facts if f.evidence_ref not in refs]
        if missing:
            raise ValueError(f"observed facts cite unknown evidence: {missing}")
        return self


class InvestigationView(_Strict):
    """GET /ai/v1/investigations/{id}."""

    investigation_id: str
    status: InvestigationStatus
    request: dict[str, Any]
    result: InvestigationResult | None = None
    created_at: datetime
    completed_at: datetime | None = None


class InvestigationList(_Strict):
    items: list[InvestigationView]
    next_cursor: str | None = None


class KnowledgeDocument(DocMeta):
    """A document sent inline: front-matter fields plus its markdown content."""

    content: str = Field(max_length=1_000_000)


class KnowledgeIngestRequest(_Strict):
    """POST /ai/v1/knowledge/ingest (task 06.03). paths are files or directories relative to
    AI_KB_PATH; documents are sent inline. With neither, the whole corpus at AI_KB_PATH is synced."""

    paths: list[Annotated[str, StringConstraints(min_length=1, max_length=512)]] = Field(
        default_factory=list, max_length=100
    )
    documents: list[KnowledgeDocument] = Field(default_factory=list, max_length=100)


class KnowledgeSearchResult(_Strict):
    """GET /ai/v1/knowledge/search: the best chunks first."""

    items: list[Hit]


class ReindexResult(_Strict):
    """POST /ai/v1/knowledge/reindex: how many chunks were re-embedded."""

    chunks: int


class ErrorDetail(BaseModel):
    message: str
    field: str | None = None


class ErrorBody(BaseModel):
    code: str
    message: str
    details: list[ErrorDetail] = Field(default_factory=list)
    request_id: str


class ErrorEnvelope(BaseModel):
    """00E §4's error envelope."""

    error: ErrorBody
