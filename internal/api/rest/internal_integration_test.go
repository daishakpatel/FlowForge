//go:build integration

package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/go-chi/chi/v5"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
)

// factBody and factsBody decode the internal read API's envelopes.
type factBody struct {
	Data        json.RawMessage `json:"data"`
	EvidenceRef string          `json:"evidence_ref"`
	Source      string          `json:"source"`
}

type factsBody struct {
	Items []struct {
		EvidenceRef string          `json:"evidence_ref"`
		Data        json.RawMessage `json:"data"`
	} `json:"items"`
	NextCursor *string `json:"next_cursor"`
}

func sameJSON(a, b json.RawMessage) bool {
	var x, y any
	return json.Unmarshal(a, &x) == nil && json.Unmarshal(b, &y) == nil && reflect.DeepEqual(x, y)
}

// exerciseInternal produces the documented responses of the internal read API (task 06.02 §8)
// for TestContract_API: 200s with evidence refs that resolve to the same records, 400s, 404s
// and 503s, redacted and bounded logs, and the AI_READ audit sample. The 401/403/429 of every
// route come from TestContract_API's loop, the database's 503 from its end.
func exerciseInternal(t *testing.T, c *contract, e *apiEnv, runID, taskID, attID string) {
	t.Helper()
	ai := e.bearer(auth.RoleAIReadonly)
	get := func(path string, headers ...string) (int, []byte, http.Header) {
		t.Helper()
		rec := c.do(t, e.raw, "GET", path, nil, append(append([]string{}, ai...), headers...)...)
		if rec.Header().Get("Cache-Control") != "no-store" {
			t.Errorf("GET %s: Cache-Control %q, want no-store", path, rec.Header().Get("Cache-Control"))
		}
		return rec.Code, rec.Body.Bytes(), rec.Header()
	}
	fact := func(path, what string) factBody {
		t.Helper()
		code, body, h := get(path)
		want(t, code, 200, what)
		f := decodeBody[factBody](t, body)
		if f.EvidenceRef == "" || h.Get(evidenceHeader) != f.EvidenceRef {
			t.Errorf("%s: evidence_ref %q, header %q", what, f.EvidenceRef, h.Get(evidenceHeader))
		}
		return f
	}
	list := func(path, what, refPrefix string) factsBody {
		t.Helper()
		code, body, _ := get(path)
		want(t, code, 200, what)
		l := decodeBody[factsBody](t, body)
		if len(l.Items) == 0 {
			t.Fatalf("%s: no items", what)
		}
		for _, it := range l.Items {
			if !strings.HasPrefix(it.EvidenceRef, refPrefix) {
				t.Errorf("%s: item ref %q, want %s…", what, it.EvidenceRef, refPrefix)
			}
		}
		return l
	}
	// resolve checks that ref resolves to exactly the record it was issued with.
	resolve := func(ref string, data json.RawMessage) {
		t.Helper()
		f := fact("/internal/v1/evidence/"+ref, "resolve "+ref)
		if f.EvidenceRef != ref || !sameJSON(f.Data, data) {
			t.Errorf("evidence %s resolved to %s (ref %s), want %s", ref, f.Data, f.EvidenceRef, data)
		}
		// Escaped as a client's quote(ref, safe="") sends it: the same record.
		if f := fact("/internal/v1/evidence/"+strings.ReplaceAll(ref, ":", "%3A"), "resolve escaped "+ref); f.EvidenceRef != ref || !sameJSON(f.Data, data) {
			t.Errorf("escaped evidence %s resolved to %s (ref %s)", ref, f.Data, f.EvidenceRef)
		}
	}

	// Fixtures: secrets in the stored log (the worker redacts on the way in; the internal API
	// must not rely on it), more lines than one read returns, and a worker.
	lines := []persistence.NewTaskLog{
		{AttemptID: attID, TaskID: taskID, RunID: runID, TS: e.clk.Now(), Level: "WARN", Message: "login password=hunter2 refused"},
		{AttemptID: attID, TaskID: taskID, RunID: runID, TS: e.clk.Now(), Level: "INFO", Message: "sent Authorization: Bearer eyJsecret.x.y",
			Fields: []byte(`{"api_key":"k-live-123","attempt":1}`)},
	}
	for i := range 520 {
		lines = append(lines, persistence.NewTaskLog{AttemptID: attID, TaskID: taskID, RunID: runID, TS: e.clk.Now(), Level: "INFO", Message: fmt.Sprintf("line %d", i)})
	}
	if err := (pg.TaskLogRepo{}).Insert(t.Context(), e.pool, lines); err != nil {
		t.Fatal(err)
	}
	now := e.clk.Now()
	if _, err := (pg.WorkerRepo{}).Upsert(t.Context(), e.pool, persistence.WorkerRegistration{WorkerID: "worker-ai", KeyID: e.keyID(auth.RoleWorker),
		TaskTypes: []string{"t"}, Queues: []string{"default"}, Capacity: 2}, now, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}

	// Runs, tasks, events, attempts.
	list("/internal/v1/runs?limit=5", "internal runs", "run:")
	code, _, _ := get("/internal/v1/runs?status=bogus")
	want(t, code, 400, "internal runs, bad status")
	run := fact("/internal/v1/runs/"+runID, "internal run")
	if run.EvidenceRef != "run:"+runID || run.Source != "postgres" || !strings.Contains(string(run.Data), `"task_counts"`) {
		t.Errorf("internal run = %+v", run)
	}
	resolve(run.EvidenceRef, run.Data)
	code, _, _ = get("/internal/v1/runs/run_missing")
	want(t, code, 404, "internal missing run")
	tasks := list("/internal/v1/runs/"+runID+"/tasks", "internal run tasks", "task:")
	resolve(tasks.Items[0].EvidenceRef, tasks.Items[0].Data)
	code, _, _ = get("/internal/v1/runs/run_missing/tasks")
	want(t, code, 404, "internal tasks of a missing run")
	events := list("/internal/v1/runs/"+runID+"/events?limit=1", "internal run events", "event:"+runID+":")
	if events.NextCursor == nil {
		t.Error("internal events: no next_cursor after a full page")
	}
	resolve(events.Items[0].EvidenceRef, events.Items[0].Data)
	code, _, _ = get("/internal/v1/runs/" + runID + "/events?cursor=garbage")
	want(t, code, 400, "internal events, bad cursor")
	code, _, _ = get("/internal/v1/runs/run_missing/events")
	want(t, code, 404, "internal events of a missing run")
	attempts := list("/internal/v1/tasks/"+taskID+"/attempts", "internal attempts", "attempt:")
	resolve(attempts.Items[0].EvidenceRef, attempts.Items[0].Data)
	code, _, _ = get("/internal/v1/tasks/task_missing/attempts")
	want(t, code, 404, "internal attempts of a missing task")

	// Logs: redacted, at most 500 lines, truncated.
	logs := fact("/internal/v1/attempts/"+attID+"/logs?limit=1000", "internal logs")
	var page struct {
		Lines     []json.RawMessage `json:"lines"`
		Truncated bool              `json:"truncated"`
	}
	if err := json.Unmarshal(logs.Data, &page); err != nil {
		t.Fatal(err)
	}
	if len(page.Lines) != 500 || !page.Truncated || logs.EvidenceRef != "log:"+attID+":1-500" {
		t.Errorf("internal logs: %d lines, truncated %v, ref %s; want 500, true, log:%s:1-500", len(page.Lines), page.Truncated, logs.EvidenceRef, attID)
	}
	for _, leak := range []string{"hunter2", "eyJsecret", "k-live-123"} {
		if strings.Contains(string(logs.Data), leak) {
			t.Errorf("internal logs leak %q", leak)
		}
	}
	resolve(logs.EvidenceRef, logs.Data)
	total := len(lines) + 1 // and the line TestContract_API stored first
	if tail := fact("/internal/v1/attempts/"+attID+"/logs?tail=2", "internal log tail"); tail.EvidenceRef != fmt.Sprintf("log:%s:%d-%d", attID, total-1, total) {
		t.Errorf("tail ref %s, want lines %d-%d", tail.EvidenceRef, total-1, total)
	}
	code, _, _ = get("/internal/v1/attempts/" + attID + "/logs?tail=0")
	want(t, code, 400, "internal logs, bad tail")
	code, _, _ = get("/internal/v1/attempts/att_missing/logs")
	want(t, code, 404, "internal logs of a missing attempt")

	// Workers, definitions, cluster, database.
	workers := list("/internal/v1/workers", "internal workers", "worker:")
	resolve(workers.Items[0].EvidenceRef, workers.Items[0].Data)
	if w := fact("/internal/v1/workers/worker-ai", "internal worker"); !strings.Contains(string(w.Data), `"lease_alive":true`) {
		t.Errorf("internal worker = %s, want lease_alive true", w.Data)
	}
	code, _, _ = get("/internal/v1/workers/worker-none")
	want(t, code, 404, "internal missing worker")
	def := fact("/internal/v1/definitions/market-data-hourly", "internal definition")
	resolve(def.EvidenceRef, def.Data)
	code, _, _ = get("/internal/v1/definitions/no-such-workflow")
	want(t, code, 404, "internal missing definition")
	if f := fact("/internal/v1/cluster/status", "internal cluster status"); f.EvidenceRef != "snapshot:cluster" || f.Source != "coordination" {
		t.Errorf("internal cluster status = %+v", f)
	}
	withPool := e.routerWith(t, func(d *Deps) { d.DBStat = e.pool.Stat })
	rec := c.do(t, withPool, "GET", "/internal/v1/db/health", nil, ai...)
	want(t, rec.Code, 200, "internal db health")
	if !strings.Contains(rec.Body.String(), `"max_conns"`) {
		t.Errorf("db health without pool statistics: %s", rec.Body)
	}

	// Market data: kafka/lag is the lag snapshot; the ohlcv ref resolves to the same windows.
	if f := fact("/internal/v1/kafka/lag", "internal kafka lag"); f.EvidenceRef != "snapshot:lag" || f.Source != "kafka" {
		t.Errorf("internal kafka lag = %+v", f)
	}
	ohlcv := fact("/internal/v1/marketdata/ohlcv?symbol=ACME&limit=5", "internal ohlcv")
	var windows struct {
		Items      json.RawMessage `json:"items"`
		NextCursor *string         `json:"next_cursor"`
	}
	if err := json.Unmarshal(ohlcv.Data, &windows); err != nil || windows.NextCursor == nil {
		t.Fatalf("internal ohlcv page %s: %v, want a next_cursor", ohlcv.Data, err)
	}
	// The ref cites the page's windows; the page's cursor is navigation, not part of the record.
	resolve(ohlcv.EvidenceRef, json.RawMessage(`{"items":`+string(windows.Items)+`,"next_cursor":null}`))
	for _, snap := range []string{"cluster", "db", "lag", "freshness", "pipeline", "symbols"} {
		fact("/internal/v1/evidence/snapshot:"+snap, "resolve snapshot:"+snap)
	}
	md := e.deps.MarketData.(*fakeMarketData)
	md.setErr(errors.New("kafka down"))
	for _, p := range []string{"/internal/v1/kafka/lag", "/internal/v1/evidence/snapshot:lag"} {
		code, _, _ = get(p)
		want(t, code, 503, p+" with Kafka down")
	}
	md.setErr(nil)

	// Unknown and out-of-range refs are 404.
	for _, ref := range []string{"bogus:x", "run:run_missing", "log:" + attID + ":9000-9001", "event:" + runID + ":999999", "snapshot:nope"} {
		code, _, _ = get("/internal/v1/evidence/" + ref)
		want(t, code, 404, "resolve "+ref)
	}

	// AI_READ audit: one row per (key, investigation), however many reads.
	for range 3 {
		get("/internal/v1/runs/"+runID, investigationHeader, "inv_contract_1")
	}
	var n int
	if err := e.pool.QueryRow(t.Context(), `SELECT count(*) FROM audit_log WHERE action = 'AI_READ' AND resource_id = 'inv_contract_1'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("%d AI_READ rows for one investigation, want 1", n)
	}

	// The configured ai-readonly rate: 1 rps bursts 2, then 429 with Retry-After.
	slow := e.routerWith(t, func(d *Deps) { d.AIReadRateLimitRPS = 1 })
	var codes []int
	var retry string
	for range 3 {
		rec := c.do(t, slow, "GET", "/internal/v1/cluster/status", nil, ai...)
		codes, retry = append(codes, rec.Code), rec.Header().Get("Retry-After")
	}
	if !reflect.DeepEqual(codes, []int{200, 200, 429}) || retry == "" {
		t.Errorf("at 1 rps: %v (Retry-After %q), want [200 200 429] with Retry-After", codes, retry)
	}
}

// TestRBAC_AIReadonlyOnlyReads walks every registered route with every method as ai-readonly
// (task 06.02 §8): only the documented GETs under /internal/v1 are allowed; every other
// request on /api/v1 or /internal/v1 is 403 (an unregistered method on /api/v1 is refused
// before RBAC, so it only has to fail).
func TestRBAC_AIReadonlyOnlyReads(t *testing.T) {
	e := newAPIEnv(t)
	ai := e.bearer(auth.RoleAIReadonly)
	methods := []string{"GET", "HEAD", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"}
	routes := map[string]map[string]bool{} // pattern → registered methods
	err := chi.Walk(e.raw, func(method, route string, _ http.Handler, _ ...func(http.Handler) http.Handler) error {
		if routes[route] == nil {
			routes[route] = map[string]bool{}
		}
		routes[route][method] = true
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	// send skips the contract check: most of these (method, route) pairs are not in the spec.
	send := func(method, path string, d time.Duration) int {
		ctx, cancel := context.WithTimeout(t.Context(), d)
		defer cancel()
		req := httptest.NewRequestWithContext(ctx, method, path, nil)
		req.Header.Set(ai[0], ai[1])
		rec := httptest.NewRecorder()
		e.raw.ServeHTTP(rec, req)
		return rec.Code
	}
	checked := 0
	for route, registered := range routes {
		internal := strings.HasPrefix(route, "/internal/v1/")
		if !internal && !strings.HasPrefix(route, "/api/v1/") {
			continue // the operational routes are public
		}
		path := specOp{path: route}.samplePath()
		for _, m := range methods {
			d := 10 * time.Second
			if route == "/api/v1/events/stream" { // a 200 would be an endless stream
				d = 200 * time.Millisecond
			}
			code := send(m, path, d)
			checked++
			switch {
			case internal && m == "GET":
				if code == http.StatusUnauthorized || code == http.StatusForbidden {
					t.Errorf("ai-readonly GET %s → %d, want it allowed", route, code)
				}
			case internal || registered[m]:
				if code != http.StatusForbidden {
					t.Errorf("ai-readonly %s %s → %d, want 403", m, route, code)
				}
			default:
				if code < 400 {
					t.Errorf("ai-readonly %s %s (not a route) → %d, want an error", m, route, code)
				}
			}
		}
	}
	if checked < 40*len(methods) {
		t.Errorf("checked only %d (route, method) pairs", checked)
	}
}
