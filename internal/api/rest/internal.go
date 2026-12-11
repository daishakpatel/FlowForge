package rest

import (
	"context"
	"encoding/json"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/api/internalread"
	"github.com/daishakpatel/flowforge/internal/api/service"
	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// The internal read API (task 06.02): GET-only routes under /internal/v1 for the AI tools, role
// ai-readonly. Every response is redacted, bounded and carries evidence refs
// (internalread.Fact, internalread.Facts); Postgres reads run in a read-only transaction with a
// 2 s statement timeout. docs/api/internal-read-api.md describes it.

const (
	evidenceHeader      = "X-FlowForge-Evidence-Ref"
	investigationHeader = "X-FlowForge-Investigation-ID"
	// maxAttemptLogRows stops a log read well past what a worker may store (1000 lines and a
	// marker, task 03.01).
	maxAttemptLogRows = 2000
	// auditSampleKeys bounds the (key, investigation) pairs AI_READ auditing remembers.
	auditSampleKeys = 10000
)

func (h *handlers) mountInternal(r chi.Router) {
	r.Get("/runs", h.irListRuns)
	r.Get("/runs/{run_id}", h.irFact(func(r *http.Request) internalread.Ref { return internalread.RunRef(chi.URLParam(r, "run_id")) }))
	r.Get("/runs/{run_id}/tasks", h.irRunTasks)
	r.Get("/runs/{run_id}/events", h.irRunEvents)
	r.Get("/tasks/{task_id}/attempts", h.irTaskAttempts)
	r.Get("/attempts/{attempt_id}/logs", h.irAttemptLogs)
	r.Get("/workers", h.irWorkers)
	r.Get("/workers/{worker_id}", h.irFact(func(r *http.Request) internalread.Ref { return internalread.WorkerRef(chi.URLParam(r, "worker_id")) }))
	r.Get("/cluster/status", h.irSnapshot("cluster"))
	r.Get("/kafka/lag", h.irSnapshot("lag"))
	r.Get("/db/health", h.irSnapshot("db"))
	r.Get("/definitions/{name}", h.irDefinition)
	r.Get("/evidence/{ref}", h.irEvidence)
	r.Get("/marketdata/ohlcv", h.irOHLCV)
	r.Get("/marketdata/symbols", h.irSnapshot("symbols"))
	r.Get("/marketdata/freshness", h.irFreshness)
	r.Get("/marketdata/lag", h.irSnapshot("lag"))
	r.Get("/marketdata/pipeline", h.irSnapshot("pipeline"))
}

// view runs fn in the internal API's read-only, time-bounded transaction.
func (h *handlers) view(ctx context.Context, fn func(ctx context.Context, q persistence.Querier) error) error {
	return internalread.ReadOnly(ctx, h.tx, fn)
}

// writeInternal writes v as JSON. Callers redact the data in it, never the envelope: a redact
// pattern must not mangle evidence refs, cursors or timestamps.
func (h *handlers) writeInternal(w http.ResponseWriter, r *http.Request, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(b); err != nil {
		logging.FromContext(r.Context()).DebugContext(r.Context(), "write response", logging.Err(err))
	}
}

func (h *handlers) writeFact(w http.ResponseWriter, r *http.Request, ref internalread.Ref, source string, data any) {
	d, err := h.red.JSON(data)
	if err != nil {
		writeError(w, r, err)
		return
	}
	w.Header().Set(evidenceHeader, ref.String())
	h.writeInternal(w, r, internalread.Fact{Data: json.RawMessage(d), EvidenceRef: ref.String(), Source: source, FetchedAt: h.clock.Now().UTC()})
}

func (h *handlers) writeFacts(w http.ResponseWriter, r *http.Request, source string, items []internalread.Item, next string) {
	f := internalread.Facts{Items: make([]internalread.Item, len(items)), Source: source, FetchedAt: h.clock.Now().UTC()}
	for i, it := range items {
		d, err := h.red.JSON(it.Data)
		if err != nil {
			writeError(w, r, err)
			return
		}
		f.Items[i] = internalread.Item{EvidenceRef: it.EvidenceRef, Data: json.RawMessage(d)}
	}
	if next != "" {
		f.NextCursor = &next
	}
	h.writeInternal(w, r, f)
}

func toItems[V any](views []V, f func(V) (internalread.Ref, any)) []internalread.Item {
	out := make([]internalread.Item, len(views))
	for i, v := range views {
		ref, data := f(v)
		out[i] = internalread.Item{EvidenceRef: ref.String(), Data: data}
	}
	return out
}

// irFact serves a single record: what resolving its ref returns.
func (h *handlers) irFact(refOf func(*http.Request) internalread.Ref) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		ref := refOf(r)
		source, data, err := h.resolve(r.Context(), ref)
		if err != nil {
			writeError(w, r, err)
			return
		}
		h.writeFact(w, r, ref, source, data)
	}
}

func (h *handlers) irSnapshot(name string) http.HandlerFunc {
	return h.irFact(func(*http.Request) internalread.Ref { return internalread.SnapshotRef(name) })
}

// irEvidence serves GET /internal/v1/evidence/{ref}: the record a ref cites, or 404.
func (h *handlers) irEvidence(w http.ResponseWriter, r *http.Request) {
	// chi matches on the escaped path when there is one, so a client that escapes the ref's colons
	// (as it should) gets them back escaped.
	raw, err := url.PathUnescape(chi.URLParam(r, "ref"))
	if err != nil {
		writeError(w, r, apperrors.NotFound("no record has this evidence ref"))
		return
	}
	ref, err := internalread.ParseRef(raw)
	if err != nil {
		writeError(w, r, err)
		return
	}
	h.irFact(func(*http.Request) internalread.Ref { return ref })(w, r)
}

// resolve reads the record ref names: Postgres records in one read-only transaction, the
// others from their live source.
func (h *handlers) resolve(ctx context.Context, ref internalread.Ref) (source string, data any, err error) {
	switch ref.Kind {
	case internalread.KindOHLCV:
		data, err = h.ohlcvRange(ctx, ref)
		return internalread.SourceTimescale, data, err
	case internalread.KindSnapshot:
		return h.snapshot(ctx, ref.ID)
	case internalread.KindWorker:
		data, err = h.worker(ctx, ref.ID)
		return internalread.SourcePostgres, data, err
	}
	err = h.view(ctx, func(ctx context.Context, q persistence.Querier) error {
		data, err = h.record(ctx, q, ref)
		return err
	})
	return internalread.SourcePostgres, data, err
}

func (h *handlers) record(ctx context.Context, q persistence.Querier, ref internalread.Ref) (any, error) {
	switch ref.Kind {
	case internalread.KindRun:
		return h.runSummary(ctx, q, ref.ID)
	case internalread.KindTask:
		v, err := h.runs.TaskRepo.Get(ctx, q, ref.ID)
		return toTask(v), err
	case internalread.KindAttempt:
		v, err := h.runs.AttemptRepo.Get(ctx, q, ref.ID)
		return toInternalAttempt(v), err
	case internalread.KindDefinition:
		v, err := h.runs.DefRepo.Get(ctx, q, ref.ID)
		return toWorkflow(v), err
	case internalread.KindEvent:
		evs, err := h.runs.EventRepo.ListByRun(ctx, q, ref.ID, ref.From-1, 1)
		if err != nil {
			return nil, err
		}
		if len(evs) == 0 || evs[0].ID != ref.From {
			return nil, apperrors.NotFound("event not found")
		}
		return toEvent(evs[0]), nil
	case internalread.KindLog:
		p, err := h.logPage(ctx, q, ref.ID, internalread.LogQuery{After: ref.From - 1, Limit: int(ref.To - ref.From + 1), NoByteLimit: true})
		if err == nil && p.Ref != ref {
			return nil, apperrors.NotFound("the attempt has no such log lines")
		}
		return p, err
	}
	return nil, apperrors.NotFound("no record has this evidence ref")
}

// runSummaryResponse is a run with the state of each of its current tasks.
type runSummaryResponse struct {
	Run        runResponse              `json:"run"`
	TaskCounts map[model.TaskStatus]int `json:"task_counts"`
	Tasks      []taskStateResponse      `json:"tasks"`
}

type taskStateResponse struct {
	EvidenceRef  string           `json:"evidence_ref"`
	ID           string           `json:"id"`
	Key          string           `json:"task_key"`
	Type         string           `json:"task_type"`
	Status       model.TaskStatus `json:"status"`
	AttemptCount int              `json:"attempt_count"`
}

func (h *handlers) runSummary(ctx context.Context, q persistence.Querier, id string) (runSummaryResponse, error) {
	run, err := h.runs.RunRepo.Get(ctx, q, id)
	if err != nil {
		return runSummaryResponse{}, err
	}
	rows, err := h.runs.TaskRepo.ListByRun(ctx, q, id)
	if err != nil {
		return runSummaryResponse{}, err
	}
	s := runSummaryResponse{Run: toRun(run), TaskCounts: map[model.TaskStatus]int{}, Tasks: []taskStateResponse{}}
	for _, t := range service.Heads(rows) {
		s.TaskCounts[t.Status]++
		s.Tasks = append(s.Tasks, taskStateResponse{EvidenceRef: internalread.TaskRef(t.ID).String(), ID: t.ID, Key: t.Key,
			Type: t.Type, Status: t.Status, AttemptCount: t.AttemptCount})
	}
	return s, nil
}

// irListRuns serves GET /internal/v1/runs?since&until&status&workflow&limit&cursor.
func (h *handlers) irListRuns(w http.ResponseWriter, r *http.Request) {
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	f, err := runFilter(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var views []persistence.RunView
	var next string
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		views, next, err = h.runs.RunRepo.List(ctx, q, f, page)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFacts(w, r, internalread.SourcePostgres, toItems(views, func(v persistence.RunView) (internalread.Ref, any) {
		return internalread.RunRef(v.ID), toRun(v)
	}), next)
}

// irRunTasks serves GET /internal/v1/runs/{run_id}/tasks: the run's current tasks (no rerun
// superseded them), in insertion order.
func (h *handlers) irRunTasks(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "run_id")
	var rows []persistence.TaskView
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		if _, err := h.runs.RunRepo.Get(ctx, q, id); err != nil {
			return err
		}
		var err error
		rows, err = h.runs.TaskRepo.ListByRun(ctx, q, id)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFacts(w, r, internalread.SourcePostgres, toItems(service.Heads(rows), func(v persistence.TaskView) (internalread.Ref, any) {
		return internalread.TaskRef(v.ID), toTask(v)
	}), "")
}

// irRunEvents serves GET /internal/v1/runs/{run_id}/events?limit&cursor, oldest first.
func (h *handlers) irRunEvents(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "run_id")
	page, err := pageParams(r)
	if err != nil {
		writeError(w, r, err)
		return
	}
	after, err := decodeEventCursor(page.Cursor)
	if err != nil {
		writeError(w, r, err)
		return
	}
	var views []persistence.EventView
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		if _, err := h.runs.RunRepo.Get(ctx, q, id); err != nil {
			return err
		}
		views, err = h.runs.EventRepo.ListByRun(ctx, q, id, after, page.Limit)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	next := ""
	if len(views) == page.Limit {
		next = encodeEventCursor(views[len(views)-1].ID)
	}
	h.writeFacts(w, r, internalread.SourcePostgres, toItems(views, func(v persistence.EventView) (internalread.Ref, any) {
		return internalread.EventRef(v.RunID, v.ID), toEvent(v)
	}), next)
}

// irTaskAttempts serves GET /internal/v1/tasks/{task_id}/attempts, by attempt number.
func (h *handlers) irTaskAttempts(w http.ResponseWriter, r *http.Request) {
	id := chi.URLParam(r, "task_id")
	var views []persistence.AttemptView
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		if _, err := h.runs.TaskRepo.Get(ctx, q, id); err != nil {
			return err
		}
		var err error
		views, err = h.runs.AttemptRepo.ListByTask(ctx, q, id)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFacts(w, r, internalread.SourcePostgres, toItems(views, func(v persistence.AttemptView) (internalread.Ref, any) {
		return internalread.AttemptRef(v.ID), toInternalAttempt(v)
	}), "")
}

// irAttemptLogs serves GET /internal/v1/attempts/{attempt_id}/logs?tail&since&limit&cursor: at
// most 500 redacted lines and 64 KiB, truncated=true when lines were left out.
func (h *handlers) irAttemptLogs(w http.ResponseWriter, r *http.Request) {
	q, err := internalread.ParseLogQuery(r.URL.Query())
	if err != nil {
		writeError(w, r, err)
		return
	}
	id := chi.URLParam(r, "attempt_id")
	var p internalread.LogPage
	if err := h.view(r.Context(), func(ctx context.Context, tx persistence.Querier) error {
		p, err = h.logPage(ctx, tx, id, q)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFact(w, r, p.Ref, internalread.SourcePostgres, p)
}

// logPage reads an attempt's whole log (task 03.01 caps it at about 1000 lines) and windows it.
func (h *handlers) logPage(ctx context.Context, q persistence.Querier, attempt string, lq internalread.LogQuery) (internalread.LogPage, error) {
	if _, err := h.runs.AttemptRepo.Get(ctx, q, attempt); err != nil {
		return internalread.LogPage{}, err
	}
	var all []persistence.TaskLogView
	for after := int64(0); len(all) < maxAttemptLogRows; {
		page, err := h.logs.List(ctx, q, attempt, after, persistence.MaxPageLimit)
		if err != nil {
			return internalread.LogPage{}, err
		}
		all = append(all, page...)
		if len(page) < persistence.MaxPageLimit {
			break
		}
		after = page[len(page)-1].ID
	}
	return internalread.WindowLogs(attempt, all, lq, h.red), nil
}

// internalWorkerResponse is a worker with its lease: lease_alive is null when the lease
// source (ClusterInfo.Alive) cannot be read.
type internalWorkerResponse struct {
	Worker     workerResponse `json:"worker"`
	LeaseAlive *bool          `json:"lease_alive"`
}

// irWorkers serves GET /internal/v1/workers: every known worker with its lease status.
func (h *handlers) irWorkers(w http.ResponseWriter, r *http.Request) {
	var views []persistence.WorkerView
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		var err error
		views, err = h.workers.List(ctx, q)
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	alive := h.leases(r.Context())
	h.writeFacts(w, r, internalread.SourcePostgres, toItems(views, func(v persistence.WorkerView) (internalread.Ref, any) {
		return internalread.WorkerRef(v.WorkerID), h.internalWorker(v, alive)
	}), "")
}

func (h *handlers) worker(ctx context.Context, id string) (internalWorkerResponse, error) {
	var v persistence.WorkerView
	if err := h.view(ctx, func(ctx context.Context, q persistence.Querier) error {
		var err error
		v, err = h.workers.Get(ctx, q, id)
		return err
	}); err != nil {
		return internalWorkerResponse{}, err
	}
	return h.internalWorker(v, h.leases(ctx)), nil
}

func (h *handlers) internalWorker(v persistence.WorkerView, alive map[string]bool) internalWorkerResponse {
	out := internalWorkerResponse{Worker: toWorker(v, h.clock.Now().Add(-h.leaseTTL))}
	if alive != nil {
		a := alive[v.WorkerID]
		out.LeaseAlive = &a
	}
	return out
}

// leases is the set of workers holding a live lease, or nil when it cannot be read.
func (h *handlers) leases(ctx context.Context) map[string]bool {
	if h.cluster.Alive == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, clusterSourceTimeout)
	defer cancel()
	ws, err := h.cluster.Alive(ctx)
	if err != nil {
		logging.FromContext(ctx).WarnContext(ctx, "worker leases unavailable", logging.Err(err))
		return nil
	}
	set := make(map[string]bool, len(ws))
	for _, w := range ws {
		set[w.WorkerID] = true
	}
	return set
}

// irDefinition serves GET /internal/v1/definitions/{name}: the definition's latest version.
func (h *handlers) irDefinition(w http.ResponseWriter, r *http.Request) {
	var v persistence.DefinitionView
	if err := h.view(r.Context(), func(ctx context.Context, q persistence.Querier) error {
		var err error
		v, err = h.runs.DefRepo.Latest(ctx, q, chi.URLParam(r, "name"))
		return err
	}); err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFact(w, r, internalread.DefinitionRef(v.ID), internalread.SourcePostgres, toWorkflow(v))
}

// snapshot reads one of the live views a snapshot ref names.
func (h *handlers) snapshot(ctx context.Context, name string) (string, any, error) {
	switch name {
	case "cluster":
		return internalread.SourceCoordination, h.readCluster(ctx), nil
	case "db":
		d, err := h.dbHealth(ctx)
		return internalread.SourcePostgres, d, err
	}
	if h.md == nil {
		return "", nil, apperrors.Unavailable("market data is not configured", mdRetryAfter, nil)
	}
	switch name {
	case "lag":
		l, err := h.md.Lag(ctx)
		return internalread.SourceKafka, l, mdUnavailable(ctx, err)
	case "symbols":
		s, err := h.md.Symbols(ctx, internalMD.maxRows)
		return internalread.SourceTimescale, newList(s, ""), mdUnavailable(ctx, err)
	case "freshness":
		f, err := h.freshness(ctx, internalMD.maxTop) // the most any ?top= read cites
		return internalread.SourceTimescale, f, err
	}
	p, errs := h.md.Pipeline(ctx)
	logPipelineErrors(ctx, errs)
	return internalread.SourceStream, p, nil
}

// irFreshness serves GET /internal/v1/marketdata/freshness?top=N (N at most 20).
func (h *handlers) irFreshness(w http.ResponseWriter, r *http.Request) {
	if !h.marketData(w, r) {
		return
	}
	top, err := topParam(r, internalMD)
	if err != nil {
		writeError(w, r, err)
		return
	}
	f, err := h.freshness(r.Context(), top)
	if err != nil {
		writeError(w, r, err)
		return
	}
	h.writeFact(w, r, internalread.SnapshotRef("freshness"), internalread.SourceTimescale, f)
}

// irOHLCV serves GET /internal/v1/marketdata/ohlcv (at most 200 rows over 24 h); its ref cites
// the windows returned, or the range asked for when there are none.
func (h *handlers) irOHLCV(w http.ResponseWriter, r *http.Request) {
	if !h.marketData(w, r) {
		return
	}
	q, err := ohlcvQuery(r, h.clock.Now(), internalMD)
	if err != nil {
		writeError(w, r, err)
		return
	}
	rows, next, err := h.ohlcvPage(r.Context(), q)
	if err != nil {
		writeError(w, r, err)
		return
	}
	ref := internalread.OHLCVRangeRef(q.Symbol, string(q.Size), q.From, q.To)
	if len(rows) > 0 {
		ref = internalread.OHLCVRef(q.Symbol, string(q.Size), rows[0].WindowStart, rows[len(rows)-1].WindowStart)
	}
	h.writeFact(w, r, ref, internalread.SourceTimescale, newList(rows, next))
}

// ohlcvRange resolves an ohlcv ref: the windows starting from ref.From through ref.To.
func (h *handlers) ohlcvRange(ctx context.Context, ref internalread.Ref) (any, error) {
	if h.md == nil {
		return nil, apperrors.Unavailable("market data is not configured", mdRetryAfter, nil)
	}
	rows, err := h.md.OHLCV(ctx, monitor.OHLCVQuery{Symbol: ref.ID, Size: domain.WindowSize(ref.Sub),
		From: time.Unix(ref.From, 0).UTC(), To: time.Unix(ref.To+1, 0).UTC(), Limit: internalMD.maxRows})
	if err != nil {
		return nil, mdUnavailable(ctx, err)
	}
	return newList(rows, ""), nil
}

// dbHealthResponse is the database's round-trip latency and connection-pool statistics.
type dbHealthResponse struct {
	LatencyMS float64         `json:"latency_ms"`
	Pool      *dbPoolResponse `json:"pool"` // null when the pool's statistics are not available
}

type dbPoolResponse struct {
	MaxConns             int32   `json:"max_conns"`
	TotalConns           int32   `json:"total_conns"`
	IdleConns            int32   `json:"idle_conns"`
	AcquiredConns        int32   `json:"acquired_conns"`
	AcquireCount         int64   `json:"acquire_count"`
	EmptyAcquireCount    int64   `json:"empty_acquire_count"`
	CanceledAcquireCount int64   `json:"canceled_acquire_count"`
	AcquireDurationMS    float64 `json:"acquire_duration_ms"`
}

// dbHealth times a read-only SELECT 1 and reads the pool's statistics.
func (h *handlers) dbHealth(ctx context.Context) (dbHealthResponse, error) {
	start := h.clock.Now()
	if err := h.view(ctx, func(ctx context.Context, q persistence.Querier) error {
		_, err := q.Exec(ctx, "SELECT 1")
		return err
	}); err != nil {
		return dbHealthResponse{}, apperrors.Unavailable("the database is unavailable", dbRetryAfter, err)
	}
	res := dbHealthResponse{LatencyMS: float64(h.clock.Now().Sub(start).Microseconds()) / 1000}
	if h.dbStat != nil {
		s := h.dbStat()
		res.Pool = &dbPoolResponse{MaxConns: s.MaxConns(), TotalConns: s.TotalConns(), IdleConns: s.IdleConns(),
			AcquiredConns: s.AcquiredConns(), AcquireCount: s.AcquireCount(), EmptyAcquireCount: s.EmptyAcquireCount(),
			CanceledAcquireCount: s.CanceledAcquireCount(), AcquireDurationMS: float64(s.AcquireDuration().Microseconds()) / 1000}
	}
	return res, nil
}

// noStoreMiddleware keeps internal responses, errors included, out of every cache.
func noStoreMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		next.ServeHTTP(w, r)
	})
}

// investigationID is the X-FlowForge-Investigation-ID header when it looks like an id, else "".
var investigationID = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// aiReadMiddleware logs every internal read at debug and audits the first read of each
// (key, investigation) as one AI_READ row: an audit summary per investigation rather than a
// row per call (the AI tools make many). It runs after RBAC, so the caller is authorized.
func aiReadMiddleware(audit persistence.AuditRepo, db persistence.Querier, sampler *internalread.AuditSampler, failures prometheus.Counter) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ww := middleware.NewWrapResponseWriter(w, r.ProtoMajor)
			next.ServeHTTP(ww, r)
			ctx := r.Context()
			status := ww.Status()
			if status == 0 {
				status = http.StatusOK
			}
			p, _ := auth.PrincipalFrom(ctx)
			inv := r.Header.Get(investigationHeader)
			if !investigationID.MatchString(inv) {
				inv = ""
			}
			route := r.Method + " " + chi.RouteContext(ctx).RoutePattern()
			log := logging.FromContext(ctx)
			log.DebugContext(ctx, "internal read", "route", route, "status", status, "key_id", p.KeyID, "investigation", inv)
			if !sampler.First(p.KeyID, inv) {
				return
			}
			e := persistence.AuditEntry{ActorKeyID: p.KeyID, ActorRole: p.Role, Action: "AI_READ", ResourceType: "investigation",
				ResourceID: inv, RequestID: requestID(ctx), Outcome: auditOutcome(status),
				Details: map[string]any{"first_route": route, "status": status}}
			wctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), auditWriteTimeout)
			defer cancel()
			if err := audit.Record(wctx, db, e); err != nil {
				sampler.Forget(p.KeyID, inv) // audit the pair at its next read
				failures.Inc()
				log.ErrorContext(ctx, "audit write failed", "action", e.Action, logging.Err(err))
			}
		})
	}
}

// internalMethodNotAllowed answers a write (any method but GET) to an /internal/v1 route: 401
// without a key, 429 over the key's rate, else 403, audited as denied. The internal API is
// read-only for everyone.
func internalMethodNotAllowed(audit, authn, limit func(http.Handler) http.Handler) http.Handler {
	return audit(authn(limit(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, r, apperrors.PermissionDenied("the internal API is read-only"))
	}))))
}

// topParam reads ?top=N for freshness, clamped to l.maxTop.
func topParam(r *http.Request, l mdLimits) (int, error) {
	top := l.defaultTop
	if s := r.URL.Query().Get("top"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return 0, apperrors.InvalidArgument("top must be a positive integer")
		}
		top = min(n, l.maxTop)
	}
	return top, nil
}
