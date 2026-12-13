// Package aiinvestigation is the AI_INVESTIGATION task handler (task 06.06): it asks the AI
// service (services/aiops) to investigate the run and returns the report as the task result,
// which the API stores with its proposals as approval requests (internal/approvals). The handler
// only reads: the AI proposes, an operator approves, FlowForge executes (ADR-015/ADR-018).
//
// Input (the task's config): question (required), optional workflow_name, task_id (the task to
// look at) and time_range {from, to}; every other key is passed on as context.
//
// Idempotent: the investigation id is derived from the run, this task and the question, and the
// AI service returns the existing investigation for an id it has seen, so a retried attempt
// picks up the investigation an earlier attempt started.
package aiinvestigation

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs/tracing"
	"github.com/daishakpatel/flowforge/internal/worker/handlers"
	"github.com/daishakpatel/flowforge/internal/workflow/model"
)

// Error codes (00E §9, 06.06).
const (
	CodeUnavailable = "AI_UNAVAILABLE"          // retryable: the AI service is down, overloaded or failing
	CodeTimeout     = "AI_TIMEOUT"              // retryable: no finished report before the task's deadline
	CodeRejected    = "AI_REQUEST_REJECTED"     // not retryable: the AI service refused the request (4xx)
	CodeTooLarge    = "AI_REPORT_TOO_LARGE"     // not retryable: the report does not fit a task result
	CodeFailed      = "AI_INVESTIGATION_FAILED" // not retryable: a retry gets the same failed investigation
)

// Limits.
const (
	maxQuestion    = 4000
	maxReportBytes = 192 << 10 // under workerapi.MaxResultBytes with room for the envelope
	maxBodyBytes   = 1 << 20
	requestTimeout = 10 * time.Second
)

// Handler implements handlers.Handler for AI_INVESTIGATION.
type Handler struct {
	URL    string       // the AI service's base URL (FF_AI_URL)
	Token  string       // its bearer token (FF_AI_TOKEN)
	Client *http.Client // nil: a client with a 10 s timeout per request
	TLS    *tls.Config  // the default client's TLS for an https FF_AI_URL (09.01); nil: system roots
	// Poll is the first delay between status reads; it doubles up to 5 s. 0: one second.
	Poll  time.Duration
	Clock clock.Clock // nil: clock.Real{}

	once sync.Once
	def  *http.Client // the default client, built once so connections are reused
}

// Result is the task result: the report and what identifies it. The API keeps a slim copy
// without Report on the task (approvals.Service.TaskResult).
type Result struct {
	InvestigationID string          `json:"investigation_id"`
	Question        string          `json:"question"`
	Status          string          `json:"status"`
	Summary         string          `json:"summary"`
	ReportRef       string          `json:"report_ref"`
	Report          json.RawMessage `json:"report"`
}

// Type implements handlers.Handler.
func (*Handler) Type() string { return model.TaskTypeAIInvestigation }

// Execute implements handlers.Handler.
func (h *Handler) Execute(ctx context.Context, tc handlers.TaskContext) (json.RawMessage, error) {
	req, err := request(tc)
	if err != nil {
		return nil, handlers.NonRetryable(handlers.CodeInvalidInput, err)
	}
	id := req["investigation_id"].(string)
	question := req["question"].(string)
	if err := h.Submit(ctx, req); err != nil {
		return nil, err
	}
	v, err := h.wait(ctx, id)
	if err != nil {
		return nil, err
	}
	// Postgres jsonb refuses \u0000; a literal "\\u0000" in text only becomes "\\ufffd".
	report := bytes.ReplaceAll(v.Result, []byte(`\u0000`), []byte("\\ufffd"))
	if len(report) == 0 {
		report = []byte("null") // the API records it as report_error
	}
	var head struct {
		Summary string `json:"summary"`
	}
	_ = json.Unmarshal(report, &head) // informational only; the API validates the report
	if v.Status == "failed" {
		return nil, handlers.NonRetryable(CodeFailed, fmt.Errorf("AI investigation %s failed: %.300s", id, head.Summary))
	}
	if len(report) > maxReportBytes {
		return nil, handlers.NonRetryable(CodeTooLarge, fmt.Errorf("the report is %d bytes; at most %d fit a task result", len(report), maxReportBytes))
	}
	if tc.Logger != nil {
		tc.Logger.Info("AI investigation finished", "investigation_id", id, "status", v.Status)
	}
	return json.Marshal(Result{
		InvestigationID: id, Question: question, Status: v.Status, Summary: head.Summary,
		ReportRef: "/api/v1/investigations/" + id, Report: report,
	})
}

// request builds the POST body from the task's config.
func request(tc handlers.TaskContext) (map[string]any, error) {
	cfg := map[string]any{}
	if len(tc.Input) > 0 {
		if err := json.Unmarshal(tc.Input, &cfg); err != nil {
			return nil, fmt.Errorf("the config is not a JSON object: %w", err)
		}
	}
	q, _ := cfg["question"].(string)
	q = strings.TrimSpace(q)
	switch {
	case q == "":
		return nil, errors.New("config.question is required")
	case len([]rune(q)) > maxQuestion:
		return nil, fmt.Errorf("config.question is longer than %d characters", maxQuestion)
	}
	sum := sha256.Sum256([]byte(tc.RunID + "|" + tc.TaskID + "|" + q))
	req := map[string]any{
		"investigation_id": hex.EncodeToString(sum[:])[:32],
		"question":         q,
		"run_id":           tc.RunID,
		"requested_by":     "flowforge:" + tc.TaskID,
	}
	extra := map[string]any{}
	for k, v := range cfg {
		switch k {
		case "question":
		case "workflow_name", "task_id", "time_range":
			req[k] = v
		default:
			extra[k] = v
		}
	}
	req["context"] = extra
	return req, nil
}

type view struct {
	Status string          `json:"status"`
	Result json.RawMessage `json:"result"`
}

// Submit starts an investigation on the AI service (POST /ai/v1/investigations); the API's
// operator proxy uses it too (07.03, approvals.AI).
func (h *Handler) Submit(ctx context.Context, req map[string]any) error {
	body, err := json.Marshal(req)
	if err != nil {
		return handlers.NonRetryable(handlers.CodeInvalidInput, err)
	}
	_, err = h.do(ctx, http.MethodPost, "/ai/v1/investigations", body)
	return err
}

// wait polls the investigation until it finishes or ctx (the task's deadline) ends.
func (h *Handler) wait(ctx context.Context, id string) (view, error) {
	delay := h.Poll
	if delay <= 0 {
		delay = time.Second
	}
	var c clock.Clock = clock.Real{}
	if h.Clock != nil {
		c = h.Clock
	}
	for {
		status, result, err := h.Fetch(ctx, id)
		if err != nil {
			return view{}, err
		}
		v := view{Status: status, Result: result}
		switch v.Status {
		case "completed", "insufficient_evidence", "failed":
			return v, nil
		}
		if err := c.Sleep(ctx, delay); err != nil {
			return view{}, timeout(id)
		}
		delay = min(2*delay, 5*time.Second)
	}
}

// Fetch reads an investigation once (GET /ai/v1/investigations/{id}): its status and, once it has
// finished, its result. The API's operator proxy uses it too (07.03, approvals.AI).
func (h *Handler) Fetch(ctx context.Context, id string) (string, json.RawMessage, error) {
	raw, err := h.do(ctx, http.MethodGet, "/ai/v1/investigations/"+id, nil)
	if err != nil {
		return "", nil, err
	}
	var v view
	if err := json.Unmarshal(raw, &v); err != nil {
		return "", nil, handlers.Retryable(CodeUnavailable, fmt.Errorf("the AI service sent an unreadable investigation: %w", err))
	}
	return v.Status, v.Result, nil
}

// do sends one request and returns the body of a 2xx response; anything else is an error with
// the code the task fails with.
// client is Client, or the default one: DefaultTransport's settings (proxy, timeouts, keep-alive)
// with TLS as its TLS configuration.
func (h *Handler) client() *http.Client {
	if h.Client != nil {
		return h.Client
	}
	h.once.Do(func() {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if h.TLS != nil {
			tr.TLSClientConfig = h.TLS
		}
		h.def = &http.Client{Timeout: requestTimeout, Transport: tr}
	})
	return h.def
}

func (h *Handler) do(ctx context.Context, method, path string, body []byte) ([]byte, error) {
	rctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(rctx, method, strings.TrimRight(h.URL, "/")+path, bytes.NewReader(body))
	if err != nil {
		return nil, handlers.NonRetryable(handlers.CodeInvalidInput, err)
	}
	req.Header.Set("Authorization", "Bearer "+h.Token)
	req.Header.Set("Content-Type", "application/json")
	tracing.Inject(ctx, req.Header) // the AI service continues the run's trace (08.01)
	resp, err := h.client().Do(req)
	if err != nil {
		if ctx.Err() != nil { // the task's deadline, not the AI service
			return nil, timeout("")
		}
		return nil, handlers.Retryable(CodeUnavailable, fmt.Errorf("%s %s: %w", method, path, err))
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxBodyBytes+1))
	switch {
	case err != nil:
		return nil, handlers.Retryable(CodeUnavailable, fmt.Errorf("%s %s: reading the response: %w", method, path, err))
	case len(raw) > maxBodyBytes:
		return nil, handlers.NonRetryable(CodeTooLarge, fmt.Errorf("%s %s: the response is larger than %d bytes", method, path, maxBodyBytes))
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return raw, nil
	case resp.StatusCode >= 500 || resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusNotFound:
		// 404: the AI service lost the investigation (a restore or a wrong URL); a retry submits
		// it again.
		return nil, handlers.Retryable(CodeUnavailable, fmt.Errorf("%s %s: the AI service answered %d", method, path, resp.StatusCode))
	}
	return nil, handlers.NonRetryable(CodeRejected, fmt.Errorf("%s %s: the AI service answered %d", method, path, resp.StatusCode))
}

func timeout(id string) error {
	return handlers.Retryable(CodeTimeout, fmt.Errorf("investigation %s did not finish before the task's deadline", id))
}
