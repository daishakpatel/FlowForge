"""The investigation tools (task 06.04; FR-AI-05, FR-AI-11): twelve typed, bounded, read-only
tools over FlowForge's internal read API and the knowledge base.

Toolbox.call(name, args, node=…) is the one entry point, and it never raises: every outcome is a
ToolResult, failures included (`error.code`), so the graph (06.05) reports missing evidence
instead of crashing. In order, a call:

1. is refused unless the node's allow-list has the tool (guardrails.NODE_TOOLS);
2. validates its arguments (ids by format, bounded windows and sizes, no unknown fields);
3. is refused once the investigation's budget is spent (budget.Budget), and is cut off when the
   budget's time runs out mid-call;
4. GETs /internal/v1 (client.FlowForgeClient, which cannot write) or searches the knowledge base;
5. has secrets scrubbed from its data (redact), is cut to max_result_bytes and then to the
   evidence bytes left (guardrails.bound), and is counted in flowforge_ai_tool_calls_total.

ToolResult.to_prompt() is what a model may see: the data only ever inside an <untrusted_data>
block. langchain_tools(node) wraps the node's tools as LangChain StructuredTools whose ToolMessage
carries that text as content and the ToolResult as its artifact.
"""

import asyncio
import json
import logging
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, Self
from urllib.parse import quote

from langchain_core.tools import BaseTool, StructuredTool
from pydantic import AwareDatetime, BaseModel, ConfigDict, Field, ValidationError, ValidationInfo, model_validator

from aiops.core.errors import AiopsError
from aiops.core.metrics import Metrics
from aiops.kb.models import DocType, KBFilter, Tag
from aiops.kb.retriever import PgVectorRetriever
from aiops.kb.store import KBStore
from aiops.obs import tracing
from aiops.providers.base import EmbeddingProvider
from aiops.tools.budget import Budget
from aiops.tools.client import Facts, FlowForgeClient, FlowForgeError
from aiops.tools.guardrails import (
    AttemptID,
    RunID,
    TaskID,
    WorkerID,
    WorkflowName,
    bound,
    json_size,
    tools_for,
    wrap_untrusted,
)
from aiops.tools.redact import scrub, scrub_value

_log = logging.getLogger("aiops.tools")

MAX_RESULT_BYTES = 24 * 1024
"""The most JSON one tool result keeps (before the investigation's evidence-byte budget)."""
MAX_LOG_LOOKBACK = timedelta(days=7)

ToolErrorCode = Literal[
    "not_allowed",
    "invalid_argument",
    "budget_exceeded",
    "unauthorized",
    "not_found",
    "rate_limited",
    "unavailable",
    "timeout",
    "bad_response",
    "internal",
]


class ToolError(BaseModel):
    """Why a tool call produced no evidence."""

    model_config = ConfigDict(frozen=True)
    code: ToolErrorCode
    message: str


class ToolResult(BaseModel):
    """The outcome of one tool call. ok results carry data and the evidence refs that cite it
    (FlowForge refs, 00E §9, or kb:<doc_id>#<chunk_index> for knowledge-base chunks); data is
    scrubbed and bounded, and truncated says something was left out."""

    model_config = ConfigDict(frozen=True)
    tool: str
    ok: bool
    data: Any = None
    evidence_refs: list[str] = Field(default_factory=list)
    truncated: bool = False
    error: ToolError | None = None
    source: str | None = None
    fetched_at: datetime | None = None

    def to_prompt(self) -> str:
        """The result as a model may see it: a trusted header, then the data (or the error's
        message, which can echo FlowForge text) inside an <untrusted_data> block."""
        if self.ok:
            fetched = self.fetched_at.isoformat() if self.fetched_at else "unknown"
            head = (
                f"tool {self.tool}: ok; source={self.source}; fetched_at={fetched}; "
                f"evidence_refs={json.dumps(self.evidence_refs)}; truncated={str(self.truncated).lower()}"
            )
            body = json.dumps(self.data, ensure_ascii=False, default=str)
        else:
            code = self.error.code if self.error else "internal"
            head = f"tool {self.tool}: error {code}; no evidence"
            body = self.error.message if self.error else ""
        return f"{head}\n{wrap_untrusted(self.tool, body)}"


def _fail(tool: str, code: ToolErrorCode, message: str) -> ToolResult:
    # The tool name goes into the trusted header, so a name that is not a tool never does.
    name = tool if tool in SPECS else "unknown"
    return ToolResult(tool=name, ok=False, error=ToolError(code=code, message=scrub(message)))


# --- arguments ----------------------------------------------------------------------------------


class _Args(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class NoArgs(_Args):
    pass


class RunArgs(_Args):
    run_id: RunID = Field(description="The run id, run_<ULID>.")


class TaskArgs(_Args):
    task_id: TaskID = Field(description="The task id, task_<ULID>.")


class LogArgs(_Args):
    attempt_id: AttemptID = Field(description="The attempt id, att_<ULID>.")
    tail: int | None = Field(None, ge=1, le=500, description="The last N lines (not with cursor).")
    limit: int | None = Field(None, ge=1, le=500, description="Lines per page (default 100).")
    since: AwareDatetime | None = Field(None, description="Only lines at or after this time, within 7 days.")
    cursor: str | None = Field(None, max_length=200, pattern=r"^[A-Za-z0-9_=.~-]+$", description="next_cursor.")

    @model_validator(mode="after")
    def _window(self, info: ValidationInfo) -> Self:
        if self.tail is not None and self.cursor is not None:
            raise ValueError("tail and cursor cannot be combined")
        now: datetime = (info.context or {}).get("now") or datetime.now(UTC)
        if self.since is not None and not now - MAX_LOG_LOOKBACK <= self.since <= now:
            raise ValueError("since must be within the last 7 days")
        return self


class WorkerArgs(_Args):
    worker_id: WorkerID | None = Field(None, description="One worker; omit for every worker.")


class FreshnessArgs(_Args):
    top: int = Field(20, ge=1, le=20, description="How many of the stalest symbols.")


class DefinitionArgs(_Args):
    name: WorkflowName = Field(description="The workflow definition's name.")


class SearchArgs(_Args):
    query: str = Field(min_length=1, max_length=500, description="What to look for.")
    tags: list[Tag] = Field(default_factory=list, max_length=5, description="Only documents with all these tags.")
    type: DocType | None = Field(None, description="Only this document type.")
    k: int = Field(4, ge=1, le=8, description="How many chunks.")


# --- the tools -----------------------------------------------------------------------------------

ROUTES: Mapping[str, tuple[str, ...]] = {
    "get_workflow_run": ("/internal/v1/runs/{run_id}",),
    "get_task_attempts": ("/internal/v1/tasks/{task_id}/attempts",),
    "get_attempt_logs": ("/internal/v1/attempts/{attempt_id}/logs",),
    "get_worker_status": ("/internal/v1/workers", "/internal/v1/workers/{worker_id}"),
    "get_scheduler_leader": ("/internal/v1/cluster/status",),
    "get_cluster_status": ("/internal/v1/cluster/status",),
    "get_kafka_lag": ("/internal/v1/kafka/lag",),
    "get_pipeline_metrics": ("/internal/v1/marketdata/pipeline",),
    "get_market_freshness": ("/internal/v1/marketdata/freshness",),
    "get_db_health": ("/internal/v1/db/health",),
    "get_definition": ("/internal/v1/definitions/{name}",),
}
"""The internal read routes each FlowForge tool GETs (the last whose path parameters are all
given); test_every_route_is_a_get_in_the_internal_spec checks them against internal.v1.yaml."""

QUERY_PARAMS: Mapping[str, tuple[str, ...]] = {
    "get_attempt_logs": ("tail", "since", "limit", "cursor"),
    "get_market_freshness": ("top",),
}


@dataclass(frozen=True)
class _Evidence:
    data: Any
    refs: list[str]
    source: str
    fetched_at: datetime
    ref_of: Callable[[dict[str, Any]], str] | None = None
    """For list data: the evidence ref of one entry, to re-derive refs after truncation."""


@dataclass(frozen=True)
class _Spec:
    description: str
    args: type[_Args]


SPECS: Mapping[str, _Spec] = {
    "get_workflow_run": _Spec("A run: its status, task counts and each current task's state.", RunArgs),
    "get_task_attempts": _Spec("A task's attempts: worker, status, error code, timing.", TaskArgs),
    "get_attempt_logs": _Spec("An attempt's log lines (redacted, at most 500).", LogArgs),
    "get_worker_status": _Spec("Workers and their lease status, or one worker.", WorkerArgs),
    "get_scheduler_leader": _Spec("Which scheduler leads, its epoch and the fenced epoch.", NoArgs),
    "get_cluster_status": _Spec("Scheduler leadership, Raft health and live workers.", NoArgs),
    "get_kafka_lag": _Spec("The market-data processor's consumer lag per partition.", NoArgs),
    "get_pipeline_metrics": _Spec("The market-data pipeline's rates and DB write latency.", NoArgs),
    "get_market_freshness": _Spec("The stalest market-data symbols and their age.", FreshnessArgs),
    "get_db_health": _Spec("FlowForge database latency and connection-pool statistics.", NoArgs),
    "search_runbooks": _Spec("Search runbooks and docs; returns cited chunks.", SearchArgs),
    "get_definition": _Spec("The latest version of a workflow definition.", DefinitionArgs),
}

TOOL_NAMES: tuple[str, ...] = tuple(SPECS)
_PLACEHOLDER = re.compile(r"\{(\w+)\}")


def _problems(e: ValidationError) -> str:
    parts = [f"{'.'.join(str(p) for p in err['loc']) or 'args'}: {err['msg']}" for err in e.errors(include_input=False)]
    return "; ".join(parts)[:500]


class Toolbox:
    """The tools of one investigation: its client, knowledge base, budget and id. Not shared
    between investigations (the budget is per investigation)."""

    def __init__(
        self,
        client: FlowForgeClient,
        *,
        kb: KBStore | None = None,
        embedder: EmbeddingProvider | None = None,
        budget: Budget | None = None,
        metrics: Metrics | None = None,
        investigation_id: str | None = None,
        max_result_bytes: int = MAX_RESULT_BYTES,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.client = client
        self.kb = kb
        self.embedder = embedder
        self.budget = budget or Budget()
        self.metrics = metrics
        self.investigation_id = investigation_id
        self.max_result_bytes = max_result_bytes
        self._now = now

    async def call(self, name: str, args: Mapping[str, Any], *, node: str) -> ToolResult:
        """Runs tool name for graph node; never raises (see the module docstring)."""
        start = time.perf_counter()
        tool = name if name in SPECS else "unknown"
        with tracing.span(f"ai.tool.{tool}", attributes={"ai.node": node}) as span:
            result = await self._call(name, args, node)
            outcome = "ok" if result.ok else (result.error.code if result.error else "internal")
            span.set_attribute("ai.tool.outcome", outcome)  # an enum: never arguments or results (08.01)
        if self.metrics is not None:
            self.metrics.tool_calls.labels(tool=tool, outcome=outcome).inc()
            self.metrics.tool_duration.labels(tool=tool).observe(time.perf_counter() - start)
        return result

    async def _call(self, name: str, args: Mapping[str, Any], node: str) -> ToolResult:
        if name not in tools_for(node):
            return _fail(name, "not_allowed", f"{name} may not be called from {node}")
        if not isinstance(args, Mapping):
            return _fail(name, "invalid_argument", "arguments must be an object")
        try:
            parsed = SPECS[name].args.model_validate(dict(args), context={"now": self._now()})
        except ValidationError as e:
            return _fail(name, "invalid_argument", _problems(e))
        if (reason := self.budget.begin_call()) is not None:
            return _fail(name, "budget_exceeded", reason)
        try:
            async with asyncio.timeout(self.budget.remaining_s()):
                found = await (
                    self._search(parsed) if isinstance(parsed, SearchArgs) else self._flowforge(name, parsed)
                )
        except FlowForgeError as e:
            return _fail(name, e.code, str(e))
        except TimeoutError:
            return _fail(name, "budget_exceeded", "the investigation time budget ran out during the call")
        except AiopsError as e:
            return _fail(name, "unavailable", f"{type(e).__name__}: {e}"[:500])
        except Exception:  # noqa: BLE001 - errors are data: nothing may reach the graph
            _log.exception("tool failed", extra={"tool": name})
            return _fail(name, "internal", "the tool failed unexpectedly")
        return self._finish(name, found)

    def _finish(self, name: str, found: _Evidence) -> ToolResult:
        data, cut = bound(scrub_value(found.data), self.max_result_bytes)
        remaining = self.budget.remaining_bytes()
        if json_size(data) > remaining:
            data, cut = bound(data, remaining)[0], True
            self.budget.spend(remaining)  # cut to what was left: the evidence budget is spent
        else:
            self.budget.spend(json_size(data))
        refs = found.refs
        if cut and found.ref_of is not None:  # a list was shortened: cite only the entries kept
            entries = data.get("items") if isinstance(data, dict) else data
            kept = [e for e in entries if isinstance(e, dict)] if isinstance(entries, list) else []
            refs = [found.ref_of(e) for e in kept]
        elif cut and isinstance(data, str) and not isinstance(found.data, str):
            refs = []  # the whole value became a truncation marker
        return ToolResult(
            tool=name,
            ok=True,
            data=data,
            evidence_refs=refs,
            truncated=cut,
            source=found.source,
            fetched_at=found.fetched_at,
        )

    async def _flowforge(self, name: str, args: _Args) -> _Evidence:
        values = args.model_dump(exclude_none=True)
        template = next(t for t in reversed(ROUTES[name]) if all(p in values for p in _PLACEHOLDER.findall(t)))
        path = template.format(**{p: quote(str(values[p]), safe="") for p in _PLACEHOLDER.findall(template)})
        params = {
            k: v.isoformat() if isinstance(v, datetime) else v
            for k, v in values.items()
            if k in QUERY_PARAMS.get(name, ())
        }
        got = await self.client.get(path, params, investigation_id=self.investigation_id)
        if isinstance(got, Facts):
            items = [i.model_dump() for i in got.items]
            data: Any = {"items": items, "next_cursor": got.next_cursor}
            refs = [i.evidence_ref for i in got.items]
            return _Evidence(data, refs, got.source, got.fetched_at, ref_of=lambda e: str(e["evidence_ref"]))
        data = got.data
        if name == "get_scheduler_leader" and isinstance(data, dict):
            data = {"coordination": data.get("coordination"), "scheduler": data.get("scheduler")}
        return _Evidence(data, [got.evidence_ref], got.source, got.fetched_at)

    async def _search(self, args: SearchArgs) -> _Evidence:
        if self.kb is None or self.embedder is None:
            raise AiopsError("no knowledge base is configured")
        retriever = PgVectorRetriever(
            store=self.kb,
            embedder=self.embedder,
            k=args.k,
            filter=KBFilter(type=args.type, tags=args.tags),
            metrics=self.metrics,
        )
        hits = await retriever.hits(args.query)
        data = [
            {
                "doc_id": h.doc_id,
                "title": h.title,
                "section": h.section,
                "path": h.path,
                "chunk_index": h.chunk_index,
                "score": round(h.score, 4),
                "content": h.content,
            }
            for h in hits
        ]
        refs = [f"kb:{h.doc_id}#{h.chunk_index}" for h in hits]
        return _Evidence(data, refs, "kb", self._now(), ref_of=lambda e: f"kb:{e['doc_id']}#{e['chunk_index']}")

    def langchain_tools(self, node: str) -> list[BaseTool]:
        """The node's tools as LangChain tools (response_format content_and_artifact): content is
        ToolResult.to_prompt(), the artifact the ToolResult. Their args schema is plain JSON
        Schema, so LangChain passes arguments through and call() validates them as data."""
        return [
            StructuredTool.from_function(
                coroutine=self._langchain_call(name, node),
                name=name,
                description=SPECS[name].description,
                args_schema=SPECS[name].args.model_json_schema(),
                response_format="content_and_artifact",
            )
            for name in sorted(tools_for(node))
        ]

    def _langchain_call(self, name: str, node: str) -> Callable[..., Awaitable[tuple[str, ToolResult]]]:
        async def run(**kwargs: Any) -> tuple[str, ToolResult]:
            result = await self.call(name, kwargs, node=node)
            return result.to_prompt(), result

        return run
