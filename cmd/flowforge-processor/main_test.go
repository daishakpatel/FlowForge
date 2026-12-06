package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// TestStatsHandler (05.09): /stats serves the processor's metrics snapshot as JSON.
func TestStatsHandler(t *testing.T) {
	t.Parallel()
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	m.Inserted.Add(42)
	m.Queued.Set(3)
	rec := httptest.NewRecorder()
	statsHandler(m).ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stats", nil))
	var s processor.Stats
	if rec.Code != 200 || rec.Header().Get("Content-Type") != "application/json" || json.Unmarshal(rec.Body.Bytes(), &s) != nil {
		t.Fatalf("GET /stats: %d %q %s", rec.Code, rec.Header().Get("Content-Type"), rec.Body)
	}
	if s.Inserted != 42 || s.QueuedBatches != 3 {
		t.Errorf("stats %+v; want inserted 42, queued 3", s)
	}
}
