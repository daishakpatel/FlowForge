//go:build e2e

package e2e

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

const fakeAIToken = "e2e-ai-token" //nolint:gosec // G101: a test-only token for the in-process fake

// fakeAI stands in for the AI service (services/aiops) in the e2e suite: it accepts every
// investigation and reports it completed with the proposals the test sets. The real service has
// its own tests (06.01–06.05); here only the contract FlowForge depends on matters.
type fakeAI struct {
	mu        sync.Mutex
	proposals []map[string]any
	posts     int
}

// startFakeAI serves the fake and points the harness's workers at it (start them afterwards).
func (h *Harness) startFakeAI(t *testing.T) *fakeAI {
	t.Helper()
	f := &fakeAI{}
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	if h.WorkerEnv == nil {
		h.WorkerEnv = map[string]string{}
	}
	h.WorkerEnv["FF_AI_URL"] = srv.URL
	h.WorkerEnv["FF_AI_TOKEN"] = fakeAIToken
	return f
}

func (f *fakeAI) propose(p ...map[string]any) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.proposals = p
}

func (f *fakeAI) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Header.Get("Authorization") != "Bearer "+fakeAIToken {
		w.WriteHeader(http.StatusUnauthorized)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := strings.TrimPrefix(r.URL.Path, "/ai/v1/investigations/")
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/ai/v1/investigations":
		f.posts++
		var body struct {
			ID string `json:"investigation_id"`
		}
		raw, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(raw, &body)
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(map[string]string{"investigation_id": body.ID, "status": "pending"})
	case r.Method == http.MethodGet && id != r.URL.Path:
		proposals := f.proposals
		if proposals == nil {
			proposals = []map[string]any{}
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"investigation_id": id, "status": "completed",
			"result": map[string]any{"status": "completed", "summary": "the work task's worker died", "proposals": proposals},
		})
	default:
		w.WriteHeader(http.StatusNotFound)
	}
}
