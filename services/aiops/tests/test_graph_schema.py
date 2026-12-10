"""The investigation result schema (task 06.05): its invariants and the published JSON Schema."""

import json
from pathlib import Path
from typing import Any

import pytest
from pydantic import ValidationError

from aiops.graph.schema import SCHEMA_FILE, InvestigationResult, result_schema

EVIDENCE = {"ref_id": "run:r1", "tool": "get_workflow_run", "params": {}, "retrieved_at": "2026-12-09T12:00:00Z"}


def _result(**kw: Any) -> dict[str, Any]:
    base: dict[str, Any] = {
        "status": "completed",
        "summary": "s",
        "evidence": [EVIDENCE | {"excerpt_hash": "ab"}],
        "observed_facts": [{"id": "F1", "statement": "run failed", "source": "postgres", "evidence_ref": "run:r1"}],
        "hypotheses": [{"statement": "h", "confidence": 0.6, "supporting_fact_ids": ["F1"]}],
        "proposals": [
            {
                "action_type": "retry_task",
                "params": {"task_id": "t1"},
                "risk": "low",
                "rationale": "transient",
                "requires_approval": True,
                "evidence_refs": ["run:r1"],
            }
        ],
    }
    return base | kw


def test_a_full_result_round_trips() -> None:
    r = InvestigationResult.model_validate(
        _result(
            insufficient_evidence=None,
            usage={"tool_calls": 3, "tokens": 120, "duration_ms": 40},
            prompt_version="v1-abc",
            citations=[{"doc_id": "incident-kafka-lag", "section": "Mitigation"}],
        )
    )
    assert InvestigationResult.model_validate_json(r.model_dump_json()) == r


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"observed_facts": [{"statement": "x", "source": "s", "evidence_ref": "run:nope"}]}, "unknown evidence"),
        ({"hypotheses": [{"statement": "h", "confidence": 0.5, "supporting_fact_ids": ["F9"]}]}, "unknown facts"),
        ({"hypotheses": [{"statement": "h", "confidence": 1.5}]}, "less than or equal"),
        ({"proposals": [_result()["proposals"][0] | {"evidence_refs": ["log:x:1-2"]}]}, "unknown evidence"),
        ({"proposals": [_result()["proposals"][0] | {"requires_approval": False}]}, "requires_approval"),
        ({"proposals": [_result()["proposals"][0] | {"action_type": "delete_run"}]}, "action_type"),
        ({"proposals": [_result()["proposals"][0] | {"risk": "med"}]}, "risk"),
    ],
)
def test_invariants_are_enforced(change: dict[str, Any], problem: str) -> None:
    with pytest.raises(ValidationError, match=problem):
        InvestigationResult.model_validate(_result(**change))


def test_the_published_json_schema_has_not_drifted() -> None:
    committed = Path(__file__).resolve().parents[1] / SCHEMA_FILE
    assert committed.is_file(), f"{SCHEMA_FILE} is missing: run make ai-schema"
    assert json.loads(committed.read_text()) == result_schema(), "the result schema drifted: run make ai-schema"


def test_the_json_schema_pins_approval_and_the_action_allow_list() -> None:
    proposal = result_schema()["$defs"]["Proposal"]["properties"]
    assert proposal["requires_approval"]["const"] is True
    assert set(proposal["action_type"]["enum"]) == {
        "retry_task",
        "replay_range",
        "manual_check",
        "scale_workers",
        "none",
    }
