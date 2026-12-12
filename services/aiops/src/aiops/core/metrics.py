"""Prometheus metrics (task 06.01), on a registry of the service's own (no global state).

Names follow 00C §10.2 (flowforge_<area>_<name>_<unit>) and are listed in 00E §11.1. Labels are
low-cardinality enums: route is the route template, never a path with ids.
"""

from prometheus_client import CollectorRegistry, Counter, Histogram, disable_created_metrics

# No <name>_created series: they double every counter's and histogram's series and nothing reads
# them (metrics/catalogue.yaml lists the names, 08.02).
disable_created_metrics()  # type: ignore[no-untyped-call]  # untyped in prometheus_client


class Metrics:
    """The service's metrics."""

    def __init__(self, registry: CollectorRegistry | None = None) -> None:
        self.registry = registry or CollectorRegistry()
        self.http_requests = Counter(
            "flowforge_ai_http_requests_total",
            "HTTP requests the AI service answered, by method, route template and status.",
            ["method", "route", "status"],
            registry=self.registry,
        )
        self.http_duration = Histogram(
            "flowforge_ai_http_request_duration_seconds",
            "HTTP request duration by route template.",
            ["route"],
            registry=self.registry,
        )
        self.provider_calls = Counter(
            "flowforge_ai_provider_calls_total",
            "LLM and embedding provider calls by provider and outcome (ok, retryable, permanent).",
            ["provider", "outcome"],
            registry=self.registry,
        )
        self.retrieval_results = Histogram(
            "flowforge_ai_retrieval_results",
            "Knowledge-base chunks returned per retrieval.",
            buckets=(0, 1, 2, 3, 5, 8, 13, 20, 50),
            registry=self.registry,
        )
        self.tool_calls = Counter(
            "flowforge_ai_tool_calls_total",
            "Investigation tool calls by tool and outcome: ok, or the ToolResult error code (06.04).",
            ["tool", "outcome"],
            registry=self.registry,
        )
        self.investigations = Counter(
            "flowforge_ai_investigations_total",
            "Finished investigations by outcome: completed, insufficient_evidence or failed (06.05).",
            ["outcome"],
            registry=self.registry,
        )
        self.investigation_duration = Histogram(
            "flowforge_ai_investigation_duration_seconds",
            "Investigation duration, from start to the stored result (06.05).",
            buckets=(1, 2, 5, 10, 20, 30, 60, 120, 300),
            registry=self.registry,
        )
        self.llm_tokens = Counter(
            "flowforge_ai_llm_tokens_total",
            "LLM tokens used by investigations, by kind: input or output (06.05).",
            ["kind"],
            registry=self.registry,
        )
        self.tool_duration = Histogram(
            "flowforge_ai_tool_call_duration_seconds",
            "Investigation tool call duration by tool, including retries (06.04).",
            ["tool"],
            registry=self.registry,
        )
