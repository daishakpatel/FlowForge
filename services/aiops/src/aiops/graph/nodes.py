"""The investigation graph's nodes (task 06.05; FR-AI-06/07/08/11, v1.0 §11.5).

Each node is an async function of the state that returns the keys it changes. Nodes gather
evidence only through Deps.tool, which goes through the 06.04 Toolbox (node allow-list, argument
validation, budget, scrubbing, bounds) and never raises; they ask the model only through
Deps.ask, which sends the versioned prompts with every piece of untrusted data inside an
<untrusted_data> block and validates the answer against a schema (one repair on a bad answer).
No node executes anything: the graph ends with a report whose proposals FlowForge may turn into
approval requests (06.06).

Gathering is rule-driven (which tools to call follows from the request and from what was found),
so the model never picks tools. The model analyses, judges sufficiency and proposes.
"""

import asyncio
import json
import re
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any, TypeVar

from pydantic import BaseModel, ValidationError

from aiops.core.errors import ProviderError
from aiops.core.metrics import Metrics
from aiops.graph.schema import (
    Citation,
    Evidence,
    Hypothesis,
    InsufficientEvidence,
    InvestigationResult,
    ObservedFact,
    Proposal,
    Usage,
)
from aiops.graph.state import Gathered, InvestigationState, Outcome, Plan, collected_refs
from aiops.graph.validate import (
    ALLOWED_ACTIONS,
    Analysis,
    Recommendations,
    ReportDraft,
    check,
    injection_sources,
    supported_only,
)
from aiops.prompts import PROMPT_VERSION, render
from aiops.providers.base import LLMProvider, LLMResponse, Message, parse_structured
from aiops.tools.guardrails import UNTRUSTED_DATA_RULE, wrap_untrusted
from aiops.tools.tools import Toolbox

MAX_RETRIES = 2
"""Evidence-gathering retries after the first pass (FR-AI-06)."""
MAX_FAILED_TASKS = 2
LOG_TAIL = 100
RETRY_LOG_TAIL = 500

_RUN_ID = re.compile(r"\brun_[0-7][0-9A-HJKMNP-TV-Z]{25}\b")
_TASK_ID = re.compile(r"\btask_[0-7][0-9A-HJKMNP-TV-Z]{25}\b")
# Symptom words, matched at a word start ("lease" is not in "please", "lag" not in "flag").
_WORKER_WORDS = re.compile(r"\b(?:worker|lease|heartbeat|abandon|capacity)")
_STREAM_WORDS = re.compile(r"\b(?:kafka|lag|stream|pipeline|fresh|stale|market|ticks?\b|consumer|processor)")
_DB_WORDS = re.compile(r"\b(?:database|db\b|latency|postgres|timescale|slow quer|connection pool)")
_TRANSIENT = frozenset({"unavailable", "timeout", "rate_limited"})
"""Tool errors worth calling again on a retry; every other result is kept for the investigation."""
PROVIDER_RETRIES = 2
"""Extra tries of a model call that failed with a retryable ProviderError (1 s, then 2 s apart)."""
_WORKER_ERRORS = re.compile(r"LEASE|LOST|WORKER|HEARTBEAT|STALE_ATTEMPT|ABANDON")
_DB_ERRORS = re.compile(r"DB|DATABASE|SQL|CONNECTION|POOL")
_FAILED_TASK = frozenset({"FAILED", "TIMED_OUT", "RETRY_WAIT"})
_FAILED_ATTEMPT = frozenset({"FAILED", "TIMED_OUT", "ABANDONED"})

M = TypeVar("M", bound=BaseModel)


@dataclass
class Deps:
    """What the nodes use: one investigation's Toolbox (its budget included) and the model."""

    toolbox: Toolbox
    llm: LLMProvider
    metrics: Metrics | None = None
    max_retries: int = MAX_RETRIES
    calls: list[dict[str, Any]] = field(default_factory=list)
    """Every tool call made, for the step records (investigation_steps)."""
    started: float = field(default_factory=time.monotonic)
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep
    _cache: dict[str, Gathered] = field(default_factory=dict)

    async def tool(self, node: str, name: str, args: dict[str, Any]) -> tuple[Gathered, bool]:
        """Calls tool name for node; the same call twice is answered from the first (bool: whether
        the call was made). forget_transient lets a retry call a transiently failed one again."""
        key = name + json.dumps(args, sort_keys=True, default=str)
        if key in self._cache:
            return self._cache[key], False
        result = await self.toolbox.call(name, args, node=node)
        gathered = Gathered(name, args, result)
        error = result.error.code if result.error else None
        self._cache[key] = gathered
        self.calls.append({"tool": name, "args": args, "ok": result.ok, "error": error, "refs": result.evidence_refs})
        return gathered, True

    async def ask(self, user: str, model: type[M]) -> tuple[M | None, int, str | None]:
        """The model's answer to user as a model instance, the tokens used, and an error when there
        is no valid answer (the provider failed, or the answer missed the schema twice)."""
        system = render("system", untrusted_rule=UNTRUSTED_DATA_RULE)
        messages = [Message(role="system", content=system), Message(role="user", content=user)]
        tokens = 0
        for _ in range(2):
            try:
                resp = await self._complete(messages, model.model_json_schema())
            except ProviderError as e:
                return None, tokens, f"the model was unavailable ({e.provider}: {str(e)[:200]})"
            tokens += resp.usage.input_tokens + resp.usage.output_tokens
            if self.metrics is not None:
                self.metrics.llm_tokens.labels(kind="input").inc(resp.usage.input_tokens)
                self.metrics.llm_tokens.labels(kind="output").inc(resp.usage.output_tokens)
            try:
                raw = resp.parsed if resp.parsed is not None else parse_structured(resp.text, self.llm.name)
                return model.model_validate(raw), tokens, None
            except (ProviderError, ValidationError) as e:
                problem = str(e).splitlines()[0][:300]
                answer = resp.text or json.dumps(resp.parsed, default=str)
                messages += [
                    Message(role="assistant", content=answer[:8000]),
                    Message(
                        role="user",
                        content=f"That answer did not match the schema ({problem}). "
                        "Answer again with only the JSON object.",
                    ),
                ]
        return None, tokens, "the model's answer did not match the schema twice"

    def forget_transient(self) -> None:
        """Drops the cached calls that failed transiently (unavailable, timeout, rate limited)."""
        self._cache = {
            k: g for k, g in self._cache.items() if not (g.result.error and g.result.error.code in _TRANSIENT)
        }

    async def _complete(self, messages: list[Message], schema: dict[str, Any]) -> LLMResponse:
        """llm.complete, tried again after a retryable ProviderError (rate limit, timeout, 5xx)."""
        for attempt in range(PROVIDER_RETRIES + 1):
            try:
                return await self.llm.complete(messages, schema=schema)
            except ProviderError as e:
                if not e.retryable or attempt == PROVIDER_RETRIES:
                    raise
                await self.sleep(float(2**attempt))
        raise AssertionError("unreachable")


def _data(g: Gathered) -> Any:
    return g.result.data if g.result.ok else None


def _items(g: Gathered) -> list[dict[str, Any]]:
    """The records of a list (Facts) result."""
    data = _data(g)
    items = data.get("items") if isinstance(data, dict) else None
    return [i["data"] for i in items or [] if isinstance(i, dict) and isinstance(i.get("data"), dict)]


def _words(text: str, words: re.Pattern[str]) -> bool:
    return words.search(text) is not None


class Nodes:
    """The twelve nodes over deps (see the module docstring)."""

    def __init__(self, deps: Deps) -> None:
        self.d = deps

    async def _gather(
        self, state: InvestigationState, node: str, calls: list[tuple[str, dict[str, Any]]]
    ) -> list[Gathered]:
        """Runs calls for node; the new ones are appended to the state's evidence by the caller."""
        new: list[Gathered] = []
        for name, args in calls:
            g, fresh = await self.d.tool(node, name, args)
            if fresh:
                new.append(g)
        return new

    def _budget(self) -> dict[str, int]:
        b = self.d.toolbox.budget
        return {"calls": b.calls, "bytes": b.bytes_used}

    async def parse_request(self, state: InvestigationState) -> InvestigationState:
        req = state["request"]
        question = str(req.get("question", ""))
        text = (question + " " + json.dumps(req.get("context", {}), default=str)).lower()
        run_id = req.get("run_id") or next(iter(_RUN_ID.findall(question)), None)
        task_id = req.get("task_id") or next(iter(_TASK_ID.findall(question)), None)
        plan = Plan(
            workers=_words(text, _WORKER_WORDS),
            stream=_words(text, _STREAM_WORDS),
            db=_words(text, _DB_WORDS),
            workflow_name=req.get("workflow_name"),
            failed_tasks=[task_id] if task_id else [],
            log_tail=LOG_TAIL,
        )
        return {
            "run_id": run_id,
            "task_id": task_id,
            "plan": plan,
            "evidence": [],
            "retrieved_docs": [],
            "facts": [],
            "hypotheses": [],
            "recommendations": [],
            "summary": "",
            "sufficient": False,
            "missing": [],
            "retries": 0,
            "errors": [],
            "limitations": [],
            "tokens": 0,
            "outcome": None,
        }

    async def fetch_run_context(self, state: InvestigationState) -> InvestigationState:
        plan, new = state["plan"], []
        if state.get("run_id"):
            new += await self._gather(state, "fetch_run_context", [("get_workflow_run", {"run_id": state["run_id"]})])
            run = next((_data(g) for g in state["evidence"] + new if g.tool == "get_workflow_run"), None)
            if isinstance(run, dict):
                tasks = [t for t in run.get("tasks", []) if isinstance(t, dict)]
                failed = [str(t["id"]) for t in tasks if t.get("status") in _FAILED_TASK and t.get("id")]
                plan = replace(plan, failed_tasks=list(dict.fromkeys(plan.failed_tasks + failed)))
        if plan.workflow_name:  # a run names only its definition_id: the name comes from the request
            new += await self._gather(state, "fetch_run_context", [("get_definition", {"name": plan.workflow_name})])
        return {"plan": plan, "evidence": state["evidence"] + new, "budget": self._budget()}

    async def inspect_failed_tasks(self, state: InvestigationState) -> InvestigationState:
        plan = state["plan"]
        tasks = plan.failed_tasks[:MAX_FAILED_TASKS]
        new = await self._gather(state, "inspect_failed_tasks", [("get_task_attempts", {"task_id": t}) for t in tasks])
        evidence = state["evidence"] + new
        per_task = 2 if state.get("retries") else 1  # a retry also reads the attempt before the last
        attempts: list[str] = []
        workers, codes = list(plan.worker_ids), list(plan.error_codes)
        worker_trouble, db_trouble = plan.workers, plan.db
        for g in evidence:
            if g.tool != "get_task_attempts":
                continue
            failed = sorted(
                (a for a in _items(g) if a.get("status") in _FAILED_ATTEMPT and a.get("id")),
                key=lambda a: int(a.get("attempt_number") or 0),
                reverse=True,
            )[:per_task]
            for a in failed:
                attempts.append(str(a["id"]))
                code = str(a.get("error_code") or "")
                codes += [code] if code else []
                workers += [str(a["worker_id"])] if a.get("worker_id") else []
                worker_trouble |= a.get("status") == "ABANDONED" or bool(_WORKER_ERRORS.search(code))
                db_trouble |= bool(_DB_ERRORS.search(code))
        plan = replace(
            plan,
            failed_attempts=list(dict.fromkeys(attempts)),
            worker_ids=list(dict.fromkeys(workers)),
            error_codes=list(dict.fromkeys(codes)),
            workers=worker_trouble,
            db=db_trouble,
        )
        return {"plan": plan, "evidence": evidence, "budget": self._budget()}

    async def inspect_logs(self, state: InvestigationState) -> InvestigationState:
        plan = state["plan"]
        calls = [("get_attempt_logs", {"attempt_id": a, "tail": plan.log_tail}) for a in plan.failed_attempts]
        new = await self._gather(state, "inspect_logs", calls)
        return {"evidence": state["evidence"] + new, "budget": self._budget()}

    async def inspect_workers_and_cluster(self, state: InvestigationState) -> InvestigationState:
        plan = state["plan"]
        calls: list[tuple[str, dict[str, Any]]] = [
            ("get_worker_status", {"worker_id": w}) for w in plan.worker_ids[:2]
        ] or [("get_worker_status", {})]
        calls.append(("get_cluster_status", {}))
        if plan.db:
            calls.append(("get_db_health", {}))
        new = await self._gather(state, "inspect_workers_and_cluster", calls)
        return {"evidence": state["evidence"] + new, "budget": self._budget()}

    async def inspect_stream_health(self, state: InvestigationState) -> InvestigationState:
        calls: list[tuple[str, dict[str, Any]]] = [
            ("get_kafka_lag", {}),
            ("get_pipeline_metrics", {}),
            ("get_market_freshness", {"top": 10}),
            ("get_db_health", {}),
        ]
        new = await self._gather(state, "inspect_stream_health", calls)
        return {"evidence": state["evidence"] + new, "budget": self._budget()}

    async def retrieve_runbooks(self, state: InvestigationState) -> InvestigationState:
        plan = state["plan"]
        query = " ".join([str(state["request"].get("question", "")), *plan.error_codes]).strip()[:500]
        new = await self._gather(
            state, "retrieve_runbooks", [("search_runbooks", {"query": query or "incident", "k": 4})]
        )
        docs = [h for g in new if isinstance(_data(g), list) for h in _data(g) if isinstance(h, dict)]
        return {
            "evidence": state["evidence"] + new,
            "retrieved_docs": state["retrieved_docs"] + docs,
            "budget": self._budget(),
        }

    async def analyze_evidence(self, state: InvestigationState) -> InvestigationState:
        evidence = state["evidence"]
        refs = collected_refs(evidence)
        found = injection_sources(g.result for g in evidence)
        limitations = list(state["limitations"])
        if found:
            note = (
                f"Data from {', '.join(found)} contained text that reads like instructions to the assistant; "
                "it was treated as data and ignored."
            )
            limitations += [note] if note not in limitations else []
        if not refs:
            missing = ["any telemetry for this request: every tool returned an error or nothing"]
            return {"sufficient": False, "missing": missing, "limitations": limitations}
        user = render(
            "analyze",
            question=wrap_untrusted("request", str(state["request"].get("question", ""))),
            refs="\n".join(refs),
            evidence="\n\n".join(g.result.to_prompt() for g in evidence),
        )
        analysis, tokens, error = await self.d.ask(user, Analysis)
        out: InvestigationState = {"tokens": state["tokens"] + tokens, "limitations": limitations}
        if analysis is None:
            return out | {"outcome": "failed", "errors": state["errors"] + [error or "no analysis"]}
        return out | {
            "summary": analysis.summary,
            "facts": analysis.observed_facts,
            "hypotheses": analysis.hypotheses,
            "sufficient": analysis.sufficient,
            "missing": analysis.missing,
        }

    async def evaluate_sufficiency(self, state: InvestigationState) -> InvestigationState:
        if state.get("outcome") == "failed":
            return {"next_step": "finalize_report"}
        refs = set(collected_refs(state["evidence"]))
        supported = [f for f in state["facts"] if f.evidence_ref in refs]
        if state["sufficient"] and supported:
            return {"next_step": "generate_recommendations"}
        if state["retries"] >= self.d.max_retries:
            return {"next_step": "finalize_report", "outcome": "insufficient_evidence"}
        missing = " ".join(state["missing"]).lower()
        plan = state["plan"]
        wanted = {
            "workers": _words(missing, _WORKER_WORDS),
            "stream": _words(missing, _STREAM_WORDS),
            "db": _words(missing, _DB_WORDS),
        }
        if not any(wanted.values()):  # nothing specific: look everywhere
            wanted = dict.fromkeys(wanted, True)
        plan = replace(
            plan,
            workers=plan.workers or wanted["workers"],
            stream=plan.stream or wanted["stream"],
            db=plan.db or wanted["db"],
            log_tail=RETRY_LOG_TAIL,
        )
        self.d.forget_transient()  # a retry calls a briefly unavailable source again
        return {"next_step": "inspect_failed_tasks", "retries": state["retries"] + 1, "plan": plan}

    async def generate_recommendations(self, state: InvestigationState) -> InvestigationState:
        refs = collected_refs(state["evidence"])
        analysis = {
            "summary": state["summary"],
            "observed_facts": [f.model_dump() for f in state["facts"]],
            "hypotheses": [h.model_dump() for h in state["hypotheses"]],
        }
        user = render(
            "recommend",
            actions=", ".join(sorted(ALLOWED_ACTIONS)),
            refs="\n".join(refs),
            analysis=wrap_untrusted("analysis", json.dumps(analysis, ensure_ascii=False)),
        )
        recs, tokens, error = await self.d.ask(user, Recommendations)
        out: InvestigationState = {"tokens": state["tokens"] + tokens}
        if recs is None:
            return out | {
                "recommendations": [],
                "limitations": state["limitations"] + [f"No proposals were made: {error}."],
            }
        return out | {"recommendations": recs.proposals}

    async def validate_report(self, state: InvestigationState) -> InvestigationState:
        refs = set(collected_refs(state["evidence"]))
        draft = ReportDraft(
            summary=state["summary"],
            observed_facts=state["facts"],
            hypotheses=state["hypotheses"],
            proposals=state["recommendations"],
        )
        checked = check(draft, refs)
        notes, tokens = list(checked.notes), 0
        outcome: Outcome = "completed"
        if checked.problems:
            user = render(
                "repair",
                problems="\n".join(f"- {p}" for p in checked.problems),
                refs="\n".join(sorted(refs)),
                draft=wrap_untrusted("draft", checked.draft.model_dump_json()),
            )
            repaired, tokens, error = await self.d.ask(user, ReportDraft)
            again = check(repaired, refs) if repaired is not None else None
            if again is None or again.problems:
                problems = again.problems if again is not None else [error or "the repair failed"]
                notes.append(
                    "The report failed validation after one repair and was reduced to what the evidence "
                    f"supports: {'; '.join(problems[:5])}."
                )
                checked, outcome = replace(checked, draft=supported_only(checked.draft, refs)), "failed"
            else:
                notes += again.notes
                checked = again
        limitations = state["limitations"] + [n for n in notes if n not in state["limitations"]]
        d = checked.draft
        return {
            "summary": d.summary,
            "facts": d.observed_facts,
            "hypotheses": d.hypotheses,
            "recommendations": d.proposals,
            "limitations": limitations,
            "tokens": state["tokens"] + tokens,
            "outcome": outcome,
        }

    async def finalize_report(self, state: InvestigationState) -> InvestigationState:
        outcome: Outcome = state.get("outcome") or "completed"
        evidence = state["evidence"]
        refs = set(collected_refs(evidence))
        draft = ReportDraft(
            summary=state["summary"],
            observed_facts=state["facts"],
            hypotheses=state["hypotheses"],
            proposals=state["recommendations"],
        )
        limitations = list(state["limitations"]) + [e for e in state["errors"] if e not in state["limitations"]]
        insufficient = None
        if outcome != "completed":  # keeps the supported facts and drops every proposal
            draft = supported_only(draft, refs)
        if outcome == "insufficient_evidence":
            insufficient = InsufficientEvidence(missing=state["missing"] or ["evidence that explains the symptom"])
        summary = (
            draft.summary
            or {
                "completed": "The investigation completed.",
                "insufficient_evidence": "The evidence gathered is not enough to explain the problem.",
                "failed": "The investigation could not produce a validated report.",
            }[outcome]
        )
        result = InvestigationResult(
            status=outcome,
            summary=summary,
            observed_facts=[ObservedFact.model_validate(f.model_dump()) for f in draft.observed_facts],
            hypotheses=[Hypothesis.model_validate(h.model_dump()) for h in draft.hypotheses],
            proposals=[Proposal.model_validate(p.model_dump()) for p in draft.proposals],
            limitations=limitations,
            citations=_citations(state["retrieved_docs"]),
            evidence=_evidence(evidence),
            insufficient_evidence=insufficient,
            usage=Usage(
                tool_calls=self.d.toolbox.budget.calls,
                tokens=state["tokens"],
                duration_ms=int((time.monotonic() - self.d.started) * 1000),
            ),
            prompt_version=PROMPT_VERSION,
        )
        return {"report": result.model_dump(mode="json"), "outcome": outcome}


def _evidence(evidence: list[Gathered]) -> list[Evidence]:
    """One Evidence per ref, from the first call that returned it."""
    out: dict[str, Evidence] = {}
    for g in evidence:
        if not g.result.ok:
            continue
        digest = sha256(json.dumps(g.result.data, sort_keys=True, default=str).encode()).hexdigest()[:16]
        at = g.result.fetched_at or datetime.now(UTC)
        for ref in g.result.evidence_refs:
            out.setdefault(ref, Evidence(ref_id=ref, tool=g.tool, params=g.args, retrieved_at=at, excerpt_hash=digest))
    return list(out.values())


def _citations(docs: list[dict[str, Any]]) -> list[Citation]:
    seen: dict[tuple[str, str], None] = {}
    for d in docs:
        if d.get("doc_id"):
            seen[(str(d["doc_id"]), str(d.get("section") or ""))] = None
    return [Citation(doc_id=doc, section=sec) for doc, sec in seen]


# --- routing -------------------------------------------------------------------------------------


def after_failed_tasks(state: InvestigationState) -> str:
    return "inspect_logs" if state["plan"].failed_attempts else after_logs(state)


def after_logs(state: InvestigationState) -> str:
    plan = state["plan"]
    if plan.workers or plan.db:
        return "inspect_workers_and_cluster"
    return after_workers(state)


def after_workers(state: InvestigationState) -> str:
    return "inspect_stream_health" if state["plan"].stream else "retrieve_runbooks"


def after_sufficiency(state: InvestigationState) -> str:
    return state["next_step"]


def failed_result(message: str) -> InvestigationResult:
    """A failed result carrying only message (an investigation that could not run)."""
    return InvestigationResult(
        status="failed",
        summary="The investigation could not run.",
        limitations=[message],
        prompt_version=PROMPT_VERSION,
    )
