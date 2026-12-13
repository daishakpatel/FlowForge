//go:build integration

package main

import (
	"bytes"
	"context"
	crand "crypto/rand"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/devcerts"
	workerv1 "github.com/daishakpatel/flowforge/internal/gen/proto/worker/v1"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/runtime"
)

// TestRun_TLSListeners (09.01 §8): with FF_TLS_* the REST API is served over TLS without client
// certificates, and the worker gRPC API, with FF_TLS_CLIENT_AUTH=require, completes a call (its
// auth then answers UNAUTHENTICATED for the missing key) only for a client certificate from the
// CA: none, an expired one, another CA's and plaintext are refused at the transport (UNAVAILABLE).
func TestRun_TLSListeners(t *testing.T) {
	db := testutil.NewFlowforgeDB(t)
	dir := t.TempDir()
	now := clock.Real{}.Now()
	ca, err := devcerts.NewCA("api test CA", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	other, err := devcerts.NewCA("other CA", now.Add(-time.Hour), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	caFile := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caFile, ca.CertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	issue := func(a *devcerts.CA, name string, from, to time.Time) config.TLS {
		t.Helper()
		cert, key, err := a.IssueFiles(dir, name, []string{"127.0.0.1", "localhost"}, from, to)
		if err != nil {
			t.Fatal(err)
		}
		return config.TLS{Cert: cert, Key: key, CA: caFile, ClientAuth: "require"}
	}
	server := issue(ca, "api", now.Add(-time.Hour), now.Add(time.Hour))

	httpAddr, grpcAddr := make(chan string, 1), make(chan string, 1)
	listen := func(ctx context.Context, network, a string) (net.Listener, error) {
		ln, err := (&net.ListenConfig{}).Listen(ctx, network, "127.0.0.1:0")
		if err == nil {
			switch a {
			case ":8080":
				httpAddr <- ln.Addr().String()
			case ":9090":
				grpcAddr <- ln.Addr().String()
			}
		}
		return ln, err
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var logs bytes.Buffer
	env := map[string]string{"FF_PG_DSN": db.DSN, "FF_TLS_CERT": server.Cert, "FF_TLS_KEY": server.Key, "FF_TLS_CA": caFile, "FF_TLS_CLIENT_AUTH": "require"}
	go func() { done <- run(ctx, envOpts(env), &logs, listen) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Errorf("run = %v", err)
		}
	}()
	var base, target string
	for base == "" || target == "" {
		select {
		case a := <-httpAddr:
			base = "https://" + a
		case a := <-grpcAddr:
			target = a
		case err := <-done:
			t.Fatalf("run exited early: %v\n%s", err, logs.String())
		case <-time.After(30 * time.Second): //nolint:forbidigo // bounded startup wait
			t.Fatal("server did not start")
		}
	}

	// REST: TLS against the CA, no client certificate needed; plaintext HTTP never reaches the API
	// (Go answers 400 "HTTP request to an HTTPS server" itself, where the API would answer 401).
	rootsOnly := server
	rootsOnly.Cert, rootsOnly.Key = "", ""
	tc, err := rootsOnly.ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	https := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{TLSClientConfig: tc}}
	testutil.WaitFor(t, func() bool { return status(t, https, base+"/api/v1/runs") == http.StatusUnauthorized }, 20*time.Second)
	if code := status(t, &http.Client{Timeout: 5 * time.Second}, strings.Replace(base, "https://", "http://", 1)+"/api/v1/runs"); code != 0 && code != http.StatusBadRequest {
		t.Errorf("plaintext HTTP answered %d, want 400 or no response", code)
	}

	// Worker gRPC: mTLS.
	call := func(s config.TLS) codes.Code {
		t.Helper()
		tc, err := s.ClientConfig()
		if err != nil {
			t.Fatal(err)
		}
		conn, err := runtime.Dial(target, "", tc)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = conn.Close() }()
		cctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		_, err = workerv1.NewWorkerServiceClient(conn).Heartbeat(cctx, &workerv1.HeartbeatRequest{})
		return grpcstatus.Code(err)
	}
	if got := call(issue(ca, "worker", now.Add(-time.Hour), now.Add(time.Hour))); got != codes.Unauthenticated {
		t.Errorf("worker certificate: %v, want Unauthenticated (TLS passed, no API key)", got)
	}
	for name, s := range map[string]config.TLS{
		"no certificate": rootsOnly,
		"expired":        issue(ca, "expired", now.Add(-2*time.Hour), now.Add(-time.Hour)),
		"another CA":     issue(other, "stranger", now.Add(-time.Hour), now.Add(time.Hour)),
		"plaintext":      {},
	} {
		if got := call(s); got != codes.Unavailable {
			t.Errorf("%s: %v, want Unavailable (refused at the transport)", name, got)
		}
	}
}

// status returns the response code of a GET, or 0 when no response came.
func status(t *testing.T, c *http.Client, url string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, url, nil)
	if err != nil {
		t.Fatal(err)
	}
	res, err := c.Do(req)
	if err != nil {
		return 0
	}
	_ = res.Body.Close()
	return res.StatusCode
}

func envOpts(env map[string]string) config.Options {
	return config.Options{LookupEnv: func(k string) (string, bool) { v, ok := env[k]; return v, ok }}
}

// TestRun_RefusesToStartWhenSchemaIsBehind: against an empty database run fails before
// listening, naming the fix.
func TestRun_RefusesToStartWhenSchemaIsBehind(t *testing.T) {
	db := testutil.NewPostgres(t)
	listened := false
	listen := func(ctx context.Context, network, addr string) (net.Listener, error) {
		listened = true
		return (&net.ListenConfig{}).Listen(ctx, network, addr)
	}
	var logs bytes.Buffer
	err := run(t.Context(), envOpts(map[string]string{"FF_PG_DSN": db.DSN}), &logs, listen)
	if err == nil || !strings.Contains(err.Error(), "flowforge-migrate up") || listened {
		t.Errorf("run = %v (listened %v); want a schema error before listening", err, listened)
	}
}

// TestRun_ServesAndStopsCleanly starts the real binary's wiring on a migrated database, checks
// readiness and an authenticated route, then stops it as SIGTERM would.
func TestRun_ServesAndStopsCleanly(t *testing.T) {
	db := testutil.NewFlowforgeDB(t)
	addr := make(chan string, 1)
	listen := func(ctx context.Context, network, a string) (net.Listener, error) {
		ln, err := (&net.ListenConfig{}).Listen(ctx, network, "127.0.0.1:0")
		if err == nil && a == ":8080" { // the HTTP listener; the gRPC one (:9090) is not reported
			addr <- ln.Addr().String()
		}
		return ln, err
	}
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var logs bytes.Buffer
	go func() {
		done <- run(ctx, envOpts(map[string]string{"FF_PG_DSN": db.DSN, "FF_AUTH_DISABLED": "true"}), &logs, listen)
	}()
	var base string
	select {
	case a := <-addr:
		base = "http://" + a
	case err := <-done:
		t.Fatalf("run exited early: %v\n%s", err, logs.String())
	case <-time.After(30 * time.Second): //nolint:forbidigo // bounded startup wait
		t.Fatal("server did not start")
	}
	client := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	for path, want := range map[string]int{"/readyz": 200, "/api/v1/runs": 200, "/openapi.json": 200} {
		req, err := http.NewRequestWithContext(t.Context(), "GET", base+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
		}
	}
	stop()
	if err := <-done; err != nil {
		t.Errorf("run = %v, want nil after shutdown", err)
	}
	if !strings.Contains(logs.String(), "authentication is disabled") {
		t.Error("no startup warning about disabled authentication")
	}
}

// startAPI runs the binary's wiring with env until the returned stop is called; it returns the
// base URL and the captured log output.
func startAPI(t *testing.T, env map[string]string) (base string, logs *bytes.Buffer, stop func()) {
	t.Helper()
	addr := make(chan string, 1)
	listen := func(ctx context.Context, network, a string) (net.Listener, error) {
		ln, err := (&net.ListenConfig{}).Listen(ctx, network, "127.0.0.1:0")
		if err == nil && a == ":8080" { // the HTTP listener; the gRPC one (:9090) is not reported
			addr <- ln.Addr().String()
		}
		return ln, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	logs = &bytes.Buffer{}
	go func() { done <- run(ctx, envOpts(env), logs, listen) }()
	select {
	case a := <-addr:
		base = "http://" + a
	case err := <-done:
		cancel()
		t.Fatalf("run exited early: %v\n%s", err, logs.String())
	case <-time.After(30 * time.Second): //nolint:forbidigo // bounded startup wait
		cancel()
		t.Fatal("server did not start")
	}
	return base, logs, func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("run = %v, want nil after shutdown", err)
		}
	}
}

func get(t *testing.T, url, token string) int {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), "GET", url, nil)
	if err != nil {
		t.Fatal(err)
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		t.Fatal(err)
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

func adminRows(t *testing.T, dsn string) int {
	t.Helper()
	conn, err := pgx.Connect(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = conn.Close(context.Background()) }()
	var n int
	if err := conn.QueryRow(t.Context(), `SELECT count(*) FROM api_keys WHERE role = 'admin'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// TestRun_BootstrapIsIdempotent: starting twice with FF_ADMIN_BOOTSTRAP_KEY stores one admin key,
// which authenticates; in dev without one, the first start prints a generated key and the
// second start neither generates nor prints another.
func TestRun_BootstrapIsIdempotent(t *testing.T) {
	db := testutil.NewFlowforgeDB(t)
	k, err := auth.GenerateKey(crand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	env := map[string]string{"FF_PG_DSN": db.DSN, "FF_ENV": "prod", "FF_ADMIN_BOOTSTRAP_KEY": k.Token,
		// 09.01 prod rules: the test database is plaintext, and the market-data DSN must not be the dev default.
		"FF_ALLOW_PLAINTEXT": "true", "FF_MD_PG_DSN": "postgres://md:test@127.0.0.1:1/marketdata?sslmode=disable"}
	for i := range 2 {
		base, logs, stop := startAPI(t, env)
		if code := get(t, base+"/api/v1/runs", k.Token); code != 200 {
			t.Errorf("start %d: bootstrap key → %d, want 200", i+1, code)
		}
		if code := get(t, base+"/api/v1/runs", ""); code != 401 {
			t.Errorf("start %d: no key → %d, want 401", i+1, code)
		}
		stop()
		if strings.Contains(logs.String(), k.Token[16:]) {
			t.Errorf("start %d logged the configured bootstrap key", i+1)
		}
	}
	if n := adminRows(t, db.DSN); n != 1 {
		t.Errorf("admin keys after two starts = %d, want 1", n)
	}

	dev := testutil.NewFlowforgeDB(t)
	_, first, stop := startAPI(t, map[string]string{"FF_PG_DSN": dev.DSN})
	stop()
	_, second, stop := startAPI(t, map[string]string{"FF_PG_DSN": dev.DSN})
	stop()
	if !strings.Contains(first.String(), "generated one (dev only, shown once): ff_") {
		t.Errorf("first dev start did not print a generated key:\n%s", first.String())
	}
	if strings.Contains(second.String(), "generated one") || adminRows(t, dev.DSN) != 1 {
		t.Errorf("second dev start generated another key (admin rows %d)", adminRows(t, dev.DSN))
	}
}
