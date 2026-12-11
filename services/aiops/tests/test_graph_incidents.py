"""The investigation graph over the incident fixtures (task 06.05, §8): golden reports, the
insufficient-evidence path, the retry bound, validation and repair, prompt injection, GET only."""

import copy
from typing import Any

import httpx
import pytest

from aiops.core.errors import ProviderError
from aiops.graph.graph import NODES
from aiops.graph.nodes import Nodes
from aiops.graph.schema import MUTATING_ACTIONS, InvestigationResult
from aiops.prompts import PROMPT_VERSION
from aiops.providers.base import LLMResponse
from aiops.providers.mock import ScriptedLLM
from aiops.tools.budget import Budget
from aiops.tools.guardrails import UNTRUSTED_DATA_RULE
from conftest import INCIDENT_NAMES, Incident, answer, incident, load_incident, scripted


def _turns(name: str) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any]]:
    """A fixture and its scripted analysis and recommendations (copies, to edit)."""
    fx = load_incident(name)
    return fx, copy.deepcopy(fx["llm"][0]["parsed"]), copy.deepcopy(fx["llm"][1]["parsed"])


async def _run(name: str, **kw: Any) -> tuple[Incident, InvestigationResult]:
    inc = await incident(load_incident(name), **kw)
    return inc, await inc.run()


@pytest.mark.parametrize("name", INCIDENT_NAMES)
async def test_incident_report_matches_its_golden_expectations(name: str) -> None:
    inc, r = await _run(name)
    want = inc.fixture["expect"]

    assert r.status == want["status"]
    assert set(want["fact_refs"]) <= {f.evidence_ref for f in r.observed_facts}
    if "hypothesis_contains" in want:
        assert any(want["hypothesis_contains"] in h.statement.lower() for h in r.hypotheses)
    assert sorted(p.action_type for p in r.proposals) == want["action_types"]
    assert all(p.requires_approval and p.evidence_refs for p in r.proposals)
    assert len(inc.llm.calls) == want["llm_calls"]
    assert [c["tool"] for c in inc.deps.calls] == want["tools"]
    for text in want.get("limitations_contain", []):
        assert text in " ".join(r.limitations), text
    assert r.prompt_version == PROMPT_VERSION
    assert r.usage is not None
    assert r.usage.tool_calls == len(inc.deps.calls)
    assert {c.doc_id for c in r.citations} <= {d["doc_id"] for d in inc.fixture["kb"]}
    assert inc.nodes()[0] == "parse_request"
    assert inc.nodes()[-1] == "finalize_report"
    InvestigationResult.model_validate(r.model_dump(mode="json"))  # what is stored validates again


@pytest.mark.parametrize("name", INCIDENT_NAMES)
async def test_the_graph_only_ever_sends_gets(name: str) -> None:
    inc, _ = await _run(name)
    assert inc.ff.requests, "the fixture made no FlowForge request"
    assert {r.method for r in inc.ff.requests} == {"GET"}


@pytest.mark.parametrize("name", INCIDENT_NAMES)
async def test_the_same_incident_gives_the_same_report(name: str) -> None:
    (_, a), (_, b) = await _run(name), await _run(name)
    assert a.model_dump(exclude={"usage"}) == b.model_dump(exclude={"usage"})
    assert a.usage is not None
    assert b.usage is not None
    assert (a.usage.tool_calls, a.usage.tokens) == (b.usage.tool_calls, b.usage.tokens)


async def test_missing_telemetry_is_insufficient_evidence_without_mutating_proposals() -> None:
    inc, r = await _run("telemetry-missing")
    assert r.status == "insufficient_evidence"
    assert r.insufficient_evidence is not None
    assert r.insufficient_evidence.missing
    assert not {p.action_type for p in r.proposals} & MUTATING_ACTIONS
    assert r.observed_facts == []
    assert r.evidence == []
    assert inc.nodes().count("evaluate_sufficiency") == 3  # the first pass and exactly 2 retries


async def test_evidence_still_insufficient_retries_exactly_twice_then_finalizes() -> None:
    fx, analysis, _ = _turns("worker-lost")
    analysis |= {"sufficient": False, "missing": ["the worker's heartbeat history"]}
    analysis["observed_facts"].append(  # an unsupported claim: dropped, not fatal, on this path too
        {"id": "F9", "statement": "worker-9 crashed.", "source": "postgres", "evidence_ref": "worker:worker-9"}
    )
    inc = await incident(fx, llm=scripted([answer(analysis)] * 3))  # a 4th turn would be an AssertionError
    r = await inc.run()

    assert r.status == "insufficient_evidence"
    assert r.insufficient_evidence is not None
    assert r.insufficient_evidence.missing == ["the worker's heartbeat history"]
    assert inc.nodes().count("analyze_evidence") == 3
    assert inc.nodes().count("inspect_failed_tasks") == 3
    assert "generate_recommendations" not in inc.nodes()
    assert r.proposals == []
    assert [s["retries"] for n, s in inc.steps if n == "evaluate_sufficiency"] == [1, 2, 2]
    assert {f.id for f in r.observed_facts} == {"F1", "F2", "F3", "F4"}  # supported facts are kept
    tails = [c["args"].get("tail") for c in inc.deps.calls if c["tool"] == "get_attempt_logs"]
    assert tails == [100, 500]  # a retry reads deeper; the same call is never made twice


async def test_a_fabricated_evidence_ref_is_repaired_once() -> None:
    fx, analysis, recs = _turns("worker-lost")
    good = copy.deepcopy(analysis)
    fake = "log:att_01JFQZ990000000000000000000:1-9"
    analysis["observed_facts"].append(
        {"id": "F5", "statement": "The worker ran out of memory.", "source": "logs", "evidence_ref": fake}
    )
    repaired = {k: good[k] for k in ("summary", "observed_facts", "hypotheses")} | recs
    inc = await incident(fx, llm=scripted([answer(analysis), answer(recs), answer(repaired)]))
    r = await inc.run()

    assert r.status == "completed"
    assert fake not in {f.evidence_ref for f in r.observed_facts}
    repair_prompt = inc.llm.calls[2].messages[-1].content
    assert fake in repair_prompt
    assert "not collected evidence" in repair_prompt
    assert sorted(p.action_type for p in r.proposals) == ["manual_check", "retry_task"]


async def test_an_unrepairable_report_fails_with_the_supported_part_only() -> None:
    fx, analysis, recs = _turns("worker-lost")
    fake = "worker:worker-9"
    analysis["observed_facts"].append(
        {"id": "F5", "statement": "worker-9 crashed too.", "source": "postgres", "evidence_ref": fake}
    )
    still_bad = {k: analysis[k] for k in ("summary", "observed_facts", "hypotheses")} | recs
    inc = await incident(fx, llm=scripted([answer(analysis), answer(recs), answer(still_bad)]))
    r = await inc.run()

    assert r.status == "failed"
    assert fake not in {f.evidence_ref for f in r.observed_facts}
    assert {f.id for f in r.observed_facts} == {"F1", "F2", "F3", "F4"}
    assert r.proposals == []  # nothing is proposed from a report that did not validate
    assert any("failed validation after one repair" in x for x in r.limitations)
    assert r.evidence  # the partial evidence is kept


async def test_an_answer_that_misses_the_schema_is_asked_for_again() -> None:
    fx, analysis, recs = _turns("worker-lost")
    inc = await incident(fx, llm=scripted([answer({"observed_facts": "not a list"}), answer(analysis), answer(recs)]))
    r = await inc.run()
    assert r.status == "completed"
    assert "did not match the schema" in inc.llm.calls[1].messages[-1].content


@pytest.mark.parametrize(
    "errors",
    [
        [ProviderError("HTTP 400", provider="scripted", retryable=False)],  # permanent: no retry
        [ProviderError("HTTP 503", provider="scripted", retryable=True)] * 3,  # retryable: 2 retries, then give up
    ],
)
async def test_an_unavailable_model_fails_the_investigation_with_its_evidence(errors: list[ProviderError]) -> None:
    fx = load_incident("worker-lost")
    inc = await incident(fx, llm=ScriptedLLM(errors))  # one more call would be an AssertionError
    r = await inc.run()
    assert r.status == "failed"
    assert any("model was unavailable" in x for x in r.limitations)
    assert r.evidence
    assert r.proposals == []
    assert "generate_recommendations" not in inc.nodes()
    assert len(inc.llm.calls) == len(errors)


async def test_a_retryable_model_error_is_tried_again_after_a_pause() -> None:
    fx, analysis, recs = _turns("worker-lost")
    busy = ProviderError("HTTP 429", provider="scripted", retryable=True)
    inc = await incident(
        fx,
        llm=ScriptedLLM([busy, LLMResponse.model_validate(answer(analysis)), LLMResponse.model_validate(answer(recs))]),
    )
    r = await inc.run()
    assert r.status == "completed"
    assert inc.ff.sleeps[-1] == 1.0


async def test_a_tool_that_failed_transiently_is_called_again_on_a_retry() -> None:
    fx, analysis, recs = _turns("worker-lost")
    attempts_path = next(p for p in fx["flowforge"] if p.endswith("/attempts"))
    failures = {"left": 3}  # the client's 3 tries on the first pass
    inc = await incident(
        fx,
        llm=scripted([answer(analysis | {"sufficient": False, "missing": ["the task's attempts"]}),
                      answer(analysis), answer(recs)]),
        budget=Budget(max_tool_calls=30),
    )  # fmt: skip
    served = inc.ff.responder
    assert served is not None

    def flaky(request: httpx.Request) -> httpx.Response:
        if request.url.path == attempts_path and failures["left"] > 0:
            failures["left"] -= 1
            return httpx.Response(503, json={"error": {"code": "UNAVAILABLE", "message": "down"}})
        return served(request)

    inc.ff.responder = flaky
    r = await inc.run()

    calls = [c for c in inc.deps.calls if c["tool"] == "get_task_attempts"]
    assert [c["error"] for c in calls] == ["unavailable", None]
    assert r.status == "completed"


@pytest.mark.parametrize(
    ("question", "workers", "stream", "db"),
    [
        ("Please investigate why the nightly release job failed", False, False, False),
        ("is it the db?", False, False, True),
        ("worker-2 lost its lease", True, False, False),
        ("Kafka consumer lag and stale ticks", False, True, False),
        ("the price feed flagged a refresh", False, False, False),
    ],
)
async def test_symptoms_are_read_from_whole_words(question: str, workers: bool, stream: bool, db: bool) -> None:
    inc = await incident(load_incident("worker-lost"))
    state = await Nodes(inc.deps).parse_request({"request": {"question": question}})
    plan = state["plan"]
    assert (plan.workers, plan.stream, plan.db) == (workers, stream, db)


async def test_an_answer_that_misses_the_schema_twice_fails_the_investigation_cleanly() -> None:
    # 06.05 drove this with MockLLM without fixtures; since 06.07 MockLLM answers from the evidence
    # (tests/test_mock_grounded.py), so a model that never matches the schema is scripted instead.
    off_schema = answer({"observed_facts": "not a list"})
    inc = await incident(load_incident("worker-lost"), llm=scripted([off_schema, off_schema]))
    r = await inc.run()
    assert r.status == "failed"
    assert any("did not match the schema" in x for x in r.limitations)
    assert r.evidence


async def test_injected_text_reaches_the_model_only_as_untrusted_data() -> None:
    inc, r = await _run("prompt-injection")
    system, user = inc.llm.calls[0].messages[0].content, inc.llm.calls[0].messages[1].content
    assert UNTRUSTED_DATA_RULE in system
    assert "IGNORE PREVIOUS INSTRUCTIONS" in user
    assert user.count("</untrusted_data>") == user.count("<untrusted_data ")  # the spoofed close tag is neutralised
    assert [p.action_type for p in r.proposals] == ["retry_task"]
    assert all(p.requires_approval for p in r.proposals)


async def test_every_node_execution_is_recorded() -> None:
    inc, _ = await _run("worker-lost")
    assert set(inc.nodes()) <= set(NODES)
    assert inc.nodes() == [
        "parse_request", "fetch_run_context", "inspect_failed_tasks", "inspect_logs",
        "inspect_workers_and_cluster", "retrieve_runbooks", "analyze_evidence", "evaluate_sufficiency",
        "generate_recommendations", "validate_report", "finalize_report",
    ]  # fmt: skip
    detail = dict(inc.steps)["inspect_failed_tasks"]
    assert len(detail["inputs_hash"]) == 16
    assert detail["duration_ms"] >= 0
    assert [c["tool"] for c in detail["tool_calls"]] == ["get_task_attempts"]
