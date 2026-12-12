//go:build integration

package pg

import (
	"io"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/testutil"
)

// TestNewPool_SessionParam: a SessionParam applies to the pool's sessions (04.07: the scheduler
// bounds how long a frozen process can sit in a transaction holding the epoch lock).
func TestNewPool_SessionParam(t *testing.T) {
	db := testutil.NewPostgres(t)
	pool, err := NewPool(t.Context(), config.Secret(db.DSN), SessionParam("idle_in_transaction_session_timeout", "30s"))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	var got string
	if err := pool.QueryRow(t.Context(), "SHOW idle_in_transaction_session_timeout").Scan(&got); err != nil {
		t.Fatal(err)
	}
	if got != "30s" {
		t.Fatalf("idle_in_transaction_session_timeout = %q, want 30s", got)
	}
}

// TestDBMetrics_QueriesAndPool (08.03): a pool built with DBMetrics.Option times every query,
// and Watch exports the pool's size and acquire waits at scrape time (DBLatencyHigh,
// DBPoolExhausted).
func TestDBMetrics_QueriesAndPool(t *testing.T) {
	db := testutil.NewPostgres(t)
	reg := obs.NewRegistry()
	m, err := NewDBMetrics(reg)
	if err != nil {
		t.Fatal(err)
	}
	pool, err := NewPool(t.Context(), config.Secret(db.DSN), m.Option(), func(c *pgxpool.Config) { c.MaxConns = 3 })
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	if err := m.Watch(reg, pool); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		if _, err := pool.Exec(t.Context(), "SELECT 1"); err != nil {
			t.Fatal(err)
		}
	}
	got := scrape(t, reg)
	if got["flowforge_db_query_duration_seconds_count"] < 4 {
		t.Errorf("query duration count %v, want at least the 4 queries", got["flowforge_db_query_duration_seconds_count"])
	}
	if got["flowforge_db_pool_max_connections"] != 3 {
		t.Errorf("max connections %v, want 3", got["flowforge_db_pool_max_connections"])
	}
	// COPY (the task_logs and workflow_tasks bulk writes) is timed too: one more observation.
	before := got["flowforge_db_query_duration_seconds_count"]
	conn, err := pool.Acquire(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Exec(t.Context(), "CREATE TEMP TABLE copy_probe (n int)"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.CopyFrom(t.Context(), pgx.Identifier{"copy_probe"}, []string{"n"}, pgx.CopyFromRows([][]any{{1}, {2}})); err != nil {
		t.Fatal(err)
	}
	conn.Release()
	if n := scrape(t, reg)["flowforge_db_query_duration_seconds_count"]; n != before+2 {
		t.Errorf("query duration count %v after a CREATE and a COPY, want %v", n, before+2)
	}
	for _, name := range []string{"flowforge_db_pool_acquired_connections", "flowforge_db_pool_empty_acquires_total", "flowforge_db_pool_empty_acquire_wait_seconds_total"} {
		if _, ok := got[name]; !ok {
			t.Errorf("%s not exported", name)
		}
	}
}

// scrape reads reg's /metrics as name → value for unlabelled series.
func scrape(t *testing.T, reg *obs.Registry) map[string]float64 {
	t.Helper()
	rec := httptest.NewRecorder()
	obs.NewServer("", reg).Handler.ServeHTTP(rec, httptest.NewRequestWithContext(t.Context(), "GET", "/metrics", nil))
	body, _ := io.ReadAll(rec.Body)
	out := map[string]float64{}
	for line := range strings.Lines(string(body)) {
		name, val, ok := strings.Cut(strings.TrimSpace(line), " ")
		if !ok || strings.HasPrefix(name, "#") || strings.Contains(name, "{") {
			continue
		}
		if v, err := strconv.ParseFloat(val, 64); err == nil {
			out[name] = v
		}
	}
	return out
}
