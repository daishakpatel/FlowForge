"""The API's request and response schemas (00E §10, task 06.01).

The investigation result models live in aiops.graph.schema (task 06.05, with
services/aiops/schemas/investigation_result.schema.json) and are re-exported here.
"""

import json
from datetime import datetime
from typing import Annotated, Any

from pydantic import BaseModel, ConfigDict, Field, StringConstraints, field_validator

from aiops.db.store import InvestigationStatus
from aiops.graph.schema import (
    Citation,
    Evidence,
    Hypothesis,
    InvestigationResult,
    ObservedFact,
    Proposal,
)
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


__all__ = ["Citation", "Evidence", "Hypothesis", "InvestigationResult", "ObservedFact", "Proposal"]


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
