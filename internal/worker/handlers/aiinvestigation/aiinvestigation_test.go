package aiinvestigation

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/worker/handlers"
)

// fakeAI is an in-process stand-in for the AI service's investigation routes.
type fakeAI struct {
	mu       sync.Mutex
	posts    []map[string]any
	gets     int
	pending  int // GETs answered "running" before the report
	status   int // non-zero: every request answers this status
	result   string
	auth     string
	finalize string // the terminal status; "" means completed
}

func (f *fakeAI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = r.Header.Get("Authorization")
	if f.status != 0 {
		w.WriteHeader(f.status)
		return
	}
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/ai/v1/investigations":
		var body map[string]any
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		f.posts = append(f.posts, body)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]any{"investigation_id": body["investigation_id"], "status": "pending"})
	case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/ai/v1/investigations/"):
		f.gets++
		if f.gets <= f.pending {
			_, _ = io.WriteString(w, `{"status":"running","result":null}`)
			return
		}
		st := f.finalize
		if st == "" {
			st = "completed"
		}
		_, _ = io.WriteString(w, `{"status":"`+st+`","result":`+f.result+`}`)
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}

const report = `{"status":"completed","summary":"the processor stalled","proposals":[{"action_type":"retry_task","params":{"task_id":"task_1"},"risk":"low","rationale":"r","requires_approval":true}]}`

func newHandler(t *testing.T, f *fakeAI) *Handler {
	t.Helper()
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	return &Handler{URL: srv.URL, Token: "tok", Client: srv.Client(), Poll: time.Millisecond}
}

func task(input string) handlers.TaskContext {
	return handlers.TaskContext{TaskID: "task_ai", AttemptID: "att_1", RunID: "run_1", Input: json.RawMessage(input)}
}

func code(t *testing.T, err error) (string, bool) {
	t.Helper()
	var he *handlers.Error
	if !errors.As(err, &he) {
		t.Fatalf("error %v is not a handlers.Error", err)
	}
	return he.Code, he.Retryable
}

// TestExecute_TLSReusesOneConnection (09.01 review): with TLS set and no Client, the handler builds
// its client once, so polling an https AI service reuses one connection instead of a handshake
// (and an idle connection left behind) per request.
func TestExecute_TLSReusesOneConnection(t *testing.T) {
	t.Parallel()
	f := &fakeAI{pending: 3, result: report}
	srv := httptest.NewUnstartedServer(f)
	var conns atomic.Int32
	srv.Config.ConnState = func(_ net.Conn, s http.ConnState) {
		if s == http.StateNew {
			conns.Add(1)
		}
	}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	pool := x509.NewCertPool()
	pool.AddCert(srv.Certificate())
	h := &Handler{URL: srv.URL, Token: "tok", TLS: &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, Poll: time.Millisecond}
	if _, err := h.Execute(t.Context(), task(`{"question":"why"}`)); err != nil {
		t.Fatal(err)
	}
	if n := conns.Load(); f.gets < 4 || n != 1 {
		t.Errorf("%d requests over %d connections, want one connection", f.gets+1, n)
	}
}

func TestExecute_ReturnsTheReportAfterPolling(t *testing.T) {
	t.Parallel()
	f := &fakeAI{pending: 2, result: report}
	out, err := newHandler(t, f).Execute(t.Context(), task(`{"question":" Why did it fail? ","workflow_name":"md","stage":"catchup"}`))
	if err != nil {
		t.Fatal(err)
	}
	var r Result
	if err := json.Unmarshal(out, &r); err != nil {
		t.Fatal(err)
	}
	if r.Status != "completed" || r.Summary != "the processor stalled" || r.ReportRef != "/api/v1/investigations/"+r.InvestigationID || string(r.Report) != report {
		t.Errorf("result %+v", r)
	}
	if f.gets != 3 || f.auth != "Bearer tok" {
		t.Errorf("gets %d, auth %q; want 3 polls with the bearer token", f.gets, f.auth)
	}
	p := f.posts[0]
	if p["question"] != "Why did it fail?" || p["run_id"] != "run_1" || p["workflow_name"] != "md" ||
		p["context"].(map[string]any)["stage"] != "catchup" || len(p["investigation_id"].(string)) != 32 {
		t.Errorf("request %v", p)
	}
}

// A retried attempt asks for the same investigation, so the AI service returns the one the first
// attempt started instead of starting another; a rerun (a new task row) starts a new one.
func TestExecute_IdempotentAcrossAttempts(t *testing.T) {
	t.Parallel()
	f := &fakeAI{result: report}
	h := newHandler(t, f)
	for _, attempt := range []string{"att_1", "att_2"} {
		tc := task(`{"question":"why"}`)
		tc.AttemptID = attempt
		if _, err := h.Execute(t.Context(), tc); err != nil {
			t.Fatal(err)
		}
	}
	rerun := task(`{"question":"why"}`)
	rerun.TaskID = "task_rerun"
	if _, err := h.Execute(t.Context(), rerun); err != nil {
		t.Fatal(err)
	}
	a, b, c := f.posts[0]["investigation_id"], f.posts[1]["investigation_id"], f.posts[2]["investigation_id"]
	if a != b || a == c {
		t.Errorf("ids %v %v %v; want the attempts to share one and the rerun to differ", a, b, c)
	}
}

// A failed investigation fails the task, not retried: a retry would ask for the same
// investigation and get the same failure. The run is then FAILED, not waiting on approvals.
func TestExecute_FailedInvestigationFailsTheTask(t *testing.T) {
	t.Parallel()
	ai := &fakeAI{finalize: "failed", result: `{"status":"failed","summary":"the model was unavailable"}`}
	_, err := newHandler(t, ai).Execute(t.Context(), task(`{"question":"why"}`))
	if c, retry := code(t, err); c != CodeFailed || retry {
		t.Fatalf("%s (retryable %v); want %s, not retryable", c, retry, CodeFailed)
	}
	if !strings.Contains(err.Error(), "the model was unavailable") {
		t.Errorf("error %q lacks the report's summary", err)
	}
	if _, err := newHandler(t, &fakeAI{finalize: "failed", result: "null"}).Execute(t.Context(), task(`{"question":"why"}`)); err == nil {
		t.Error("a failed investigation without a result succeeded")
	}
}

// Postgres jsonb refuses the \u0000 escape, so a report carrying one could never be stored.
func TestExecute_NULEscapesAreReplaced(t *testing.T) {
	t.Parallel()
	ai := &fakeAI{result: `{"status":"completed","summary":"a\u0000b","proposals":[]}`}
	out, err := newHandler(t, ai).Execute(t.Context(), task(`{"question":"why"}`))
	if err != nil {
		t.Fatal(err)
	}
	var r Result
	if err := json.Unmarshal(out, &r); err != nil || strings.Contains(string(out), `\u0000`) || r.Summary != "a\ufffdb" {
		t.Errorf("result %s (%v); want no \\u0000 and the summary a\\ufffdb", out, err)
	}
	// The text \u0000 (an escaped backslash) must stay valid JSON.
	ai = &fakeAI{result: `{"status":"completed","summary":"x\\u0000y","proposals":[]}`}
	out, err = newHandler(t, ai).Execute(t.Context(), task(`{"question":"why"}`))
	if err != nil || json.Unmarshal(out, &r) != nil || r.Summary != `x\ufffdy` {
		t.Errorf("result %s (%v); want the summary x\\ufffdy as text", out, err)
	}
}

func TestExecute_Errors(t *testing.T) {
	t.Parallel()
	big := `{"status":"completed","summary":"` + strings.Repeat("x", maxReportBytes) + `"}`
	tests := []struct {
		name      string
		ai        *fakeAI
		input     string
		wantCode  string
		wantRetry bool
	}{
		{"AI 500 is retryable", &fakeAI{status: 500}, `{"question":"why"}`, CodeUnavailable, true},
		{"AI 429 is retryable", &fakeAI{status: 429}, `{"question":"why"}`, CodeUnavailable, true},
		{"AI 401 is not", &fakeAI{status: 401}, `{"question":"why"}`, CodeRejected, false},
		{"AI 422 is not", &fakeAI{status: 422}, `{"question":"why"}`, CodeRejected, false},
		{"no question", &fakeAI{}, `{"stage":"x"}`, handlers.CodeInvalidInput, false},
		{"config not an object", &fakeAI{}, `[1]`, handlers.CodeInvalidInput, false},
		{"report too large", &fakeAI{result: big}, `{"question":"why"}`, CodeTooLarge, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			_, err := newHandler(t, tt.ai).Execute(t.Context(), task(tt.input))
			if c, retry := code(t, err); c != tt.wantCode || retry != tt.wantRetry {
				t.Errorf("%s (retryable %v); want %s (retryable %v)", c, retry, tt.wantCode, tt.wantRetry)
			}
		})
	}
}

func TestExecute_DeadlineIsAITimeout(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	_, err := newHandler(t, &fakeAI{pending: 1 << 30}).Execute(ctx, task(`{"question":"why"}`))
	if c, retry := code(t, err); c != CodeTimeout || !retry {
		t.Errorf("%s (retryable %v); want a retryable %s", c, retry, CodeTimeout)
	}
}

func TestExecute_UnreachableIsUnavailable(t *testing.T) {
	t.Parallel()
	srv := httptest.NewServer(http.NotFoundHandler())
	url := srv.URL
	srv.Close() // nothing listens there now
	_, err := (&Handler{URL: url, Token: "tok"}).Execute(t.Context(), task(`{"question":"why"}`))
	if c, retry := code(t, err); c != CodeUnavailable || !retry {
		t.Errorf("%s (retryable %v); want a retryable %s", c, retry, CodeUnavailable)
	}
}
