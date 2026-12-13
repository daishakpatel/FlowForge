// Package rest is flowforge-api's HTTP layer (task 02.04): the chi router, the middleware chain,
// the 00E §4 error envelope, and handlers that translate between JSON and internal/api/service.
// Handlers contain no SQL and no business rules beyond input parsing.
package rest

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/api/internalread"
	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/api/sse"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/ids"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/persistence"
)

// Deps is what the router needs. All fields are required.
type Deps struct {
	Workflows *service.WorkflowService
	Runs      *service.RunService
	Auth      auth.Authenticator
	IDs       ids.Generator // request ids
	Clock     clock.Clock   // request latency
	Logger    *slog.Logger
	Metrics   *obs.Registry
	// Ready backs /readyz: nil when Postgres is reachable and the schema is current.
	Ready func(context.Context) error

	// Task 02.05: API keys, audit and rate limiting.
	DB           persistence.Querier
	Tx           persistence.TxManager
	APIKeys      persistence.APIKeyRepo
	Audit        persistence.AuditRepo
	RateLimitRPS float64 // per key; burst is twice this (FF_API_RATE_LIMIT_RPS)

	// Task 03.01: workers and task logs.
	Workers        persistence.WorkerRepo
	Logs           persistence.TaskLogRepo
	WorkerLeaseTTL time.Duration // FF_WORKER_LEASE_TTL; older ACTIVE workers are reported LOST

	// Task 03.07: the SSE stream GET /api/v1/events/stream.
	Events *sse.Handler

	// Task 03.08: cron triggers.
	Triggers *service.TriggerService

	// Task 04.07: GET /api/v1/cluster/status.
	Cluster ClusterInfo

	// Task 05.09: the /marketdata routes; nil answers 503.
	MarketData MarketData

	// Task 06.02: the internal read API. AIReadRateLimitRPS is each ai-readonly key's rate
	// (FF_AI_READ_RATE_LIMIT_RPS; burst twice that), 0 for the service-role default. Redactor
	// masks secrets in its responses (nil: the built-in patterns only). DBStat reports the
	// pool for /internal/v1/db/health (nil: pool null).
	AIReadRateLimitRPS float64
	Redactor           *internalread.Redactor
	DBStat             func() *pgxpool.Stat

	// Task 06.06: approvals and stored AI reports; nil answers 503.
	Approvals Approvals
}

type handlers struct {
	workflows *service.WorkflowService
	runs      *service.RunService
	db        persistence.Querier
	tx        persistence.TxManager
	keys      persistence.APIKeyRepo
	auth      auth.Authenticator
	clock     clock.Clock
	workers   persistence.WorkerRepo
	logs      persistence.TaskLogRepo
	leaseTTL  time.Duration
	events    *sse.Handler
	triggers  *service.TriggerService
	cluster   ClusterInfo
	md        MarketData
	red       *internalread.Redactor
	dbStat    func() *pgxpool.Stat
	approvals Approvals
}

// NewRouter builds the API router. Every request passes RequestID → Recover → Logging →
// BodyLimit(1 MiB) → Timeout(30 s, SSE exempt). Each /api/v1 route then passes Audit → Auth →
// RateLimit → RBAC, as per-route middleware so the matched route pattern is known (an unknown
// /api/v1 path is a plain 404). The operational routes (/healthz, /readyz, /metrics,
// /openapi.json) are unauthenticated and not rate limited (00E §9).
func NewRouter(d Deps) (chi.Router, error) {
	m, err := newHTTPMetrics(d.Metrics)
	if err != nil {
		return nil, err
	}
	spec, err := specJSON()
	if err != nil {
		return nil, err
	}
	h := &handlers{workflows: d.Workflows, runs: d.Runs, db: d.DB, tx: d.Tx, keys: d.APIKeys, auth: d.Auth, clock: d.Clock,
		workers: d.Workers, logs: d.Logs, leaseTTL: d.WorkerLeaseTTL, events: d.Events, triggers: d.Triggers, cluster: d.Cluster, md: d.MarketData,
		red: d.Redactor, dbStat: d.DBStat, approvals: d.Approvals}
	if h.red == nil {
		h.red, _ = internalread.NewRedactor(nil) // no patterns, no error
	}
	acl := routeACL()
	lim := newLimiter(d.Clock, d.RateLimitRPS, 2*d.RateLimitRPS)
	guard := newFailureGuard(d.Clock) // one lockout for both route trees (09.01)
	lim.aiRPS = d.AIReadRateLimitRPS

	r := chi.NewRouter()
	r.Use(tracing.Middleware, requestIDMiddleware(d.IDs, d.Logger), recoverMiddleware, loggingMiddleware(m, d.Clock),
		bodyLimitMiddleware, timeoutMiddleware)
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, apperrors.NotFound("no such route"))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, apperrors.InvalidArgument("method not allowed on this route"))
	})

	r.Get("/healthz", healthz)
	r.Get("/readyz", readyz(d.Ready))
	r.Method(http.MethodGet, "/metrics", obs.NewServer("", d.Metrics).Handler)
	r.Get("/openapi.json", serveSpec(spec))

	r.Route("/api/v1", func(r chi.Router) {
		r.Group(func(r chi.Router) {
			r.Use(auditMiddleware(d.Audit, d.DB, m.auditFailures), authMiddleware(d.Auth, guard), rateLimitMiddleware(lim), rbacMiddleware(acl))
			r.Post("/workflows", h.createWorkflow)
			r.Get("/workflows", h.listWorkflows)
			r.Get("/workflows/{id}", h.getWorkflow)
			r.Get("/workflows/by-name/{name}", h.getWorkflowByName)
			r.Post("/workflows/{id}/runs", h.startRun)
			r.Get("/runs", h.listRuns)
			r.Get("/runs/{run_id}", h.getRun)
			r.Post("/runs/{run_id}/cancel", h.cancelRun)
			r.Post("/runs/{run_id}/pause", h.pauseRun)
			r.Post("/runs/{run_id}/resume", h.resumeRun)
			r.Post("/runs/{run_id}/rerun", h.rerunRun)
			r.Post("/runs/{run_id}/retry", h.retryRun)
			r.Get("/runs/{run_id}/tasks", h.listRunTasks)
			r.Get("/runs/{run_id}/events", h.listRunEvents)
			r.Get("/tasks/{task_id}", h.getTask)
			r.Get("/tasks/{task_id}/attempts", h.listTaskAttempts)
			r.Get("/me", me)
			r.Post("/api-keys", h.createAPIKey)
			r.Get("/api-keys", h.listAPIKeys)
			r.Delete("/api-keys/{key_id}", h.revokeAPIKey)
			r.Post("/api-keys/{key_id}/rotate", h.rotateAPIKey) // 09.01
			r.Get("/workers", h.listWorkers)
			r.Get("/cluster/status", h.clusterStatus)
			r.Get("/attempts/{attempt_id}", h.getAttempt) // 07.03: evidence links resolve attempt refs
			r.Get("/attempts/{attempt_id}/logs", h.listAttemptLogs)
			r.Get("/events/stream", h.streamEvents)
			r.Post("/triggers", h.createTrigger)
			r.Get("/triggers", h.listTriggers)
			r.Get("/triggers/{trigger_id}", h.getTrigger)
			r.Patch("/triggers/{trigger_id}", h.updateTrigger)
			r.Delete("/triggers/{trigger_id}", h.deleteTrigger)
			r.Get("/marketdata/ohlcv", h.mdOHLCV(publicMD))
			r.Get("/marketdata/symbols", h.mdSymbols(publicMD))
			r.Get("/marketdata/freshness", h.mdFreshness(publicMD))
			r.Get("/marketdata/lag", h.mdLag)
			r.Get("/marketdata/pipeline", h.mdPipeline)
			r.Get("/marketdata/quality", h.mdQuality(publicMD))
			r.Get("/approvals", h.listApprovals)
			r.Get("/approvals/{approval_id}", h.getApproval)
			r.Post("/approvals/{approval_id}/approve", h.approve)
			r.Post("/approvals/{approval_id}/reject", h.reject)
			r.Get("/investigations", h.listInvestigations)
			r.Post("/investigations", h.createInvestigation) // 07.03: the operator proxy
			r.Get("/investigations/{investigation_id}", h.getInvestigation)
		})
	})
	// The internal read API for the AI tools (task 06.02): GET only, role ai-readonly, redacted
	// and bounded. Any other method on its routes is 403 (401 without a key), never 405.
	audit := auditMiddleware(d.Audit, d.DB, m.auditFailures)
	r.Route("/internal/v1", func(r chi.Router) {
		r.Use(noStoreMiddleware)
		r.MethodNotAllowed(internalMethodNotAllowed(audit, authMiddleware(d.Auth, guard), rateLimitMiddleware(lim)).ServeHTTP)
		r.Group(func(r chi.Router) { // a Group, so the middleware sees the full route pattern (RBAC)
			r.Use(audit, authMiddleware(d.Auth, guard), rateLimitMiddleware(lim), rbacMiddleware(acl),
				aiReadMiddleware(d.Audit, d.DB, internalread.NewAuditSampler(auditSampleKeys), m.auditFailures))
			h.mountInternal(r)
		})
	})
	return r, nil
}

func newHTTPMetrics(reg *obs.Registry) (httpMetrics, error) {
	requests, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_http_requests_total", Help: "HTTP requests by route pattern, method and status code.",
	}, "route", "method", "code")
	if err != nil {
		return httpMetrics{}, fmt.Errorf("register http requests metric: %w", err)
	}
	duration, err := reg.Histogram(prometheus.HistogramOpts{
		Name: "flowforge_http_request_duration_seconds", Help: "HTTP request latency by route pattern and method.",
		Buckets: prometheus.DefBuckets,
	}, "route", "method")
	if err != nil {
		return httpMetrics{}, fmt.Errorf("register http duration metric: %w", err)
	}
	auditFailures, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_audit_write_failures_total", Help: "Audit rows that could not be written (the request still proceeded).",
	})
	if err != nil {
		return httpMetrics{}, fmt.Errorf("register audit failures metric: %w", err)
	}
	return httpMetrics{requests: requests, duration: duration, auditFailures: auditFailures.WithLabelValues()}, nil
}
