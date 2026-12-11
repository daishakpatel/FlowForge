"""MockLLM's answer to an unrecorded analysis or recommendations prompt (task 06.07): built from the
prompt's own evidence, so AI_MODE=mock completes an investigation of a live run (the full-loop e2e
test and Compose) instead of failing it."""

import json
from pathlib import Path

from aiops.graph.validate import Analysis, Recommendations, ReportDraft
from aiops.prompts import render
from aiops.providers.base import Message
from aiops.providers.mock import MockLLM
from aiops.tools.guardrails import wrap_untrusted
from conftest import incident as make_incident
from conftest import load_incident, scripted

RUN = "run_01JFQR01000000000000000000"
FAILED = "task_01JFQT01000000000000000000"
DONE = "task_01JFQS01000000000000000000"


def run_evidence(status: str = "FAILED") -> str:
    tasks = [
        {"evidence_ref": f"task:{FAILED}", "id": FAILED, "task_key": "wait_for_catchup", "task_type": "HTTP",
         "status": status, "attempt_count": 2},
        {"evidence_ref": f"task:{DONE}", "id": DONE, "task_key": "prepare", "task_type": "NOOP",
         "status": "SUCCEEDED", "attempt_count": 1},
    ]  # fmt: skip
    data = {"run": {"id": RUN, "status": "RUNNING"}, "task_counts": {status: 1, "SUCCEEDED": 1}, "tasks": tasks}
    return f"tool get_workflow_run: ok\n{wrap_untrusted('get_workflow_run', json.dumps(data))}"


def analyze_prompt(evidence: str, refs: list[str]) -> list[Message]:
    user = render("analyze", question=wrap_untrusted("request", "Why?"), refs="\n".join(refs), evidence=evidence)
    return [Message(role="system", content="s"), Message(role="user", content=user)]


async def test_an_analysis_cites_the_failed_tasks(tmp_path: Path) -> None:
    refs = [f"run:{RUN}", f"task:{FAILED}", f"task:{DONE}"]
    r = await MockLLM(tmp_path).complete(analyze_prompt(run_evidence(), refs), schema=Analysis.model_json_schema())
    a = Analysis.model_validate(r.parsed)
    assert a.sufficient is True
    assert [f.evidence_ref for f in a.observed_facts] == [f"run:{RUN}", f"run:{RUN}"]  # the run shows the task
    assert "wait_for_catchup" in a.observed_facts[1].statement
    assert FAILED in a.observed_facts[1].statement
    assert a.hypotheses[0].supporting_fact_ids == ["F2"]
    assert r.model == "mock"


async def test_without_a_failed_task_the_analysis_asks_for_more(tmp_path: Path) -> None:
    refs = [f"run:{RUN}", f"task:{FAILED}", f"task:{DONE}"]
    r = await MockLLM(tmp_path).complete(
        analyze_prompt(run_evidence("SUCCEEDED"), refs), schema=Analysis.model_json_schema()
    )
    a = Analysis.model_validate(r.parsed)
    assert a.sufficient is False
    assert a.missing
    assert a.hypotheses == []


async def test_without_the_runs_ref_nothing_is_cited(tmp_path: Path) -> None:
    r = await MockLLM(tmp_path).complete(
        analyze_prompt(run_evidence(), ["snapshot:cluster"]), schema=Analysis.model_json_schema()
    )
    assert r.parsed["observed_facts"] == []
    assert r.parsed["sufficient"] is False


async def test_recommendations_retry_each_failed_task_fact(tmp_path: Path) -> None:
    fact = {
        "id": "F2",
        "statement": f"Task w ({FAILED}) ended FAILED.",
        "source": "flowforge",
        "evidence_ref": f"run:{RUN}",
    }
    analysis = {
        "observed_facts": [{"id": "F1", "statement": "read", "source": "flowforge", "evidence_ref": f"run:{RUN}"}, fact]
    }
    user = render("recommend", actions="retry_task", refs=f"run:{RUN}",
                  analysis=wrap_untrusted("analysis", json.dumps(analysis)))  # fmt: skip
    r = await MockLLM(tmp_path).complete(
        [Message(role="user", content=user)], schema=Recommendations.model_json_schema()
    )
    [p] = Recommendations.model_validate(r.parsed).proposals
    assert (p.action_type, p.params, p.evidence_refs) == ("retry_task", {"task_id": FAILED}, [f"run:{RUN}"])


async def test_other_prompts_keep_the_text_fallback(tmp_path: Path) -> None:
    msgs = [Message(role="user", content="hello")]
    for schema in (None, ReportDraft.model_json_schema()):
        r = await MockLLM(tmp_path).complete(msgs, schema=schema)
        assert r.parsed is None
        assert r.text.startswith("mock response ")


async def test_a_recorded_fixture_still_wins(tmp_path: Path) -> None:
    msgs = analyze_prompt(run_evidence(), [f"task:{FAILED}"])
    schema = Analysis.model_json_schema()
    (tmp_path / f"{MockLLM.key(msgs, None, schema)}.json").write_text(json.dumps({"text": "recorded"}))
    assert (await MockLLM(tmp_path).complete(msgs, schema=schema)).text == "recorded"


async def test_mock_mode_completes_an_investigation_of_a_failed_run(tmp_path: Path) -> None:
    inc = await make_incident(load_incident("worker-lost"), llm=scripted([]))
    inc.deps.llm = MockLLM(tmp_path)
    r = await inc.run()
    assert r.status == "completed"
    assert [(p.action_type, p.params) for p in r.proposals] == [("retry_task", {"task_id": FAILED})]
    assert all(p.requires_approval for p in r.proposals)


async def test_a_run_with_many_failed_tasks_stays_within_the_schema_limits(tmp_path: Path) -> None:
    ids = [f"task_01JFQT{n:02d}000000000000000000" for n in range(25)]
    tasks = [{"evidence_ref": f"task:{t}", "id": t, "task_key": f"k{n}", "status": "FAILED"} for n, t in enumerate(ids)]
    evidence = f"tool get_workflow_run: ok\n{wrap_untrusted('get_workflow_run', json.dumps({'tasks': tasks}))}"
    llm = MockLLM(tmp_path)
    r = await llm.complete(analyze_prompt(evidence, [f"run:{RUN}"]), schema=Analysis.model_json_schema())
    a = Analysis.model_validate(r.parsed)  # at most 20 supporting fact ids per hypothesis
    user = render("recommend", actions="retry_task", refs=f"run:{RUN}",
                  analysis=wrap_untrusted("analysis", a.model_dump_json()))  # fmt: skip
    r = await llm.complete([Message(role="user", content=user)], schema=Recommendations.model_json_schema())
    assert len(Recommendations.model_validate(r.parsed).proposals) == 3  # recommend.md: at most three
