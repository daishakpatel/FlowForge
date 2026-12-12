"""The investigation graph (task 06.05; FR-AI-06, v1.0 §11.5): LangGraph over the nodes in nodes.py.

    parse_request → fetch_run_context → inspect_failed_tasks ─┬→ inspect_logs ─┐
                                                              └───────────────┤
        ┌─ (worker or DB symptoms) inspect_workers_and_cluster ←──────────────┤
        ├─ (stream symptoms) inspect_stream_health ←──────────────────────────┤
        └→ retrieve_runbooks → analyze_evidence → evaluate_sufficiency
              sufficient                        → generate_recommendations → validate_report → finalize_report
              not yet, retries < 2             → inspect_failed_tasks (deeper logs, wider checks)
              not after 2 retries, or failed   → finalize_report (insufficient_evidence / failed)

Every node execution is reported to on_step (persisted as investigation_steps): the node, a hash
of its input state, the tool calls it made and its duration. The graph has no checkpointer: a
crashed investigation is restarted from the beginning (it is deterministic given the same data
and model answers) and its steps are rewritten.
"""

import json
import time
from collections.abc import Awaitable, Callable, Hashable
from dataclasses import asdict, is_dataclass
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any, Protocol

from langgraph.graph import END, START, StateGraph
from langgraph.graph.state import CompiledStateGraph
from pydantic import BaseModel

from aiops.graph.nodes import (
    Deps,
    Nodes,
    after_failed_tasks,
    after_logs,
    after_sufficiency,
    after_workers,
)
from aiops.graph.schema import InvestigationResult
from aiops.graph.state import InvestigationState
from aiops.obs import tracing

NODES = (
    "parse_request",
    "fetch_run_context",
    "inspect_failed_tasks",
    "inspect_logs",
    "inspect_workers_and_cluster",
    "inspect_stream_health",
    "retrieve_runbooks",
    "analyze_evidence",
    "evaluate_sufficiency",
    "generate_recommendations",
    "validate_report",
    "finalize_report",
)
RECURSION_LIMIT = 60
"""LangGraph's step bound: far above the longest path (12 nodes plus 7 more for each of 2 retries)."""


class _NodeFn(Protocol):
    async def __call__(self, state: InvestigationState) -> InvestigationState: ...


StepSink = Callable[[str, dict[str, Any], datetime, datetime], Awaitable[None]]
"""Receives (node, detail, started_at, finished_at) after each node."""


def _plain(value: Any) -> Any:
    if isinstance(value, BaseModel):
        return value.model_dump(mode="json")
    if is_dataclass(value) and not isinstance(value, type):
        return asdict(value)
    return str(value)


def _inputs_hash(state: InvestigationState) -> str:
    return sha256(json.dumps(state, sort_keys=True, default=_plain).encode()).hexdigest()[:16]


def investigation_graph(deps: Deps, on_step: StepSink | None = None) -> CompiledStateGraph[Any, Any, Any, Any]:
    """The compiled investigation graph over deps (one investigation's tools and model)."""
    nodes = Nodes(deps)

    def recorded(name: str) -> _NodeFn:
        fn: Callable[[InvestigationState], Awaitable[InvestigationState]] = getattr(nodes, name)

        async def run(state: InvestigationState) -> InvestigationState:
            started, t0, calls_before = datetime.now(UTC), time.perf_counter(), len(deps.calls)
            digest = _inputs_hash(state)
            with tracing.span(f"ai.node.{name}"):
                out = await fn(state)
            if on_step is not None:
                detail = {
                    "inputs_hash": digest,
                    "tool_calls": deps.calls[calls_before:],
                    "duration_ms": int((time.perf_counter() - t0) * 1000),
                    "retries": out.get("retries", state.get("retries", 0)),
                }
                await on_step(name, detail, started, datetime.now(UTC))
            return out

        return run

    g = StateGraph(InvestigationState)
    for name in NODES:
        g.add_node(name, recorded(name))
    g.add_edge(START, "parse_request")
    g.add_edge("parse_request", "fetch_run_context")
    g.add_edge("fetch_run_context", "inspect_failed_tasks")
    g.add_conditional_edges(
        "inspect_failed_tasks",
        after_failed_tasks,
        _to("inspect_logs", "inspect_workers_and_cluster", "inspect_stream_health", "retrieve_runbooks"),
    )
    g.add_conditional_edges(
        "inspect_logs", after_logs, _to("inspect_workers_and_cluster", "inspect_stream_health", "retrieve_runbooks")
    )
    g.add_conditional_edges(
        "inspect_workers_and_cluster", after_workers, _to("inspect_stream_health", "retrieve_runbooks")
    )
    g.add_edge("inspect_stream_health", "retrieve_runbooks")
    g.add_edge("retrieve_runbooks", "analyze_evidence")
    g.add_edge("analyze_evidence", "evaluate_sufficiency")
    g.add_conditional_edges(
        "evaluate_sufficiency",
        after_sufficiency,
        _to("inspect_failed_tasks", "generate_recommendations", "finalize_report"),
    )
    g.add_edge("generate_recommendations", "validate_report")
    g.add_edge("validate_report", "finalize_report")
    g.add_edge("finalize_report", END)
    return g.compile()


def _to(*names: str) -> dict[Hashable, str]:
    return {n: n for n in names}


async def run_investigation(
    investigation_id: str, request: dict[str, Any], deps: Deps, on_step: StepSink | None = None
) -> InvestigationResult:
    """Runs the graph for one investigation and returns its validated result. Tool and model
    failures are part of the result; only a bug raises."""
    graph = investigation_graph(deps, on_step)
    state: InvestigationState = {"investigation_id": investigation_id, "request": request}
    with tracing.span("ai.investigation", attributes={"ai.investigation_id": investigation_id}):
        final = await graph.ainvoke(state, {"recursion_limit": RECURSION_LIMIT})
    return InvestigationResult.model_validate(final["report"])
