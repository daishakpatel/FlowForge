package main

import (
	"context"
	"io"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/testutil"
)

func TestMain(m *testing.M) { testutil.LeakCheck(m) }

// TestServe_DrainsInFlightRequestOnShutdown: a request in progress when the stop signal arrives
// (ctx is the NotifyContext of SIGTERM in main) completes with its response, and serve returns
// nil afterwards.
func TestServe_DrainsInFlightRequestOnShutdown(t *testing.T) {
	inHandler, release := make(chan struct{}), make(chan struct{})
	srv := &http.Server{
		ReadHeaderTimeout: time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			close(inHandler)
			<-release
			_, _ = io.WriteString(w, "done")
		}),
	}
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, stop := context.WithCancel(context.Background())
	served := make(chan error, 1)
	go func() { served <- serve(ctx, srv, ln, 10*time.Second) }()

	type result struct {
		body string
		err  error
	}
	got := make(chan result, 1)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	go func() {
		req, err := http.NewRequestWithContext(context.Background(), "GET", "http://"+ln.Addr().String()+"/slow", nil)
		if err != nil {
			got <- result{err: err}
			return
		}
		resp, err := client.Do(req)
		if err != nil {
			got <- result{err: err}
			return
		}
		defer func() { _ = resp.Body.Close() }()
		b, err := io.ReadAll(resp.Body)
		got <- result{string(b), err}
	}()

	<-inHandler
	stop() // SIGTERM
	select {
	case err := <-served:
		t.Fatalf("serve returned %v before the in-flight request finished", err)
	case <-time.After(100 * time.Millisecond): //nolint:forbidigo // bounded wait proving serve is still draining
	}
	close(release)
	if r := <-got; r.err != nil || r.body != "done" {
		t.Errorf("in-flight request = %q, %v; want it to complete", r.body, r.err)
	}
	if err := <-served; err != nil {
		t.Errorf("serve = %v, want nil after a graceful drain", err)
	}
}

// TestNotReadyFirst_ReadinessFailsBeforeTheServerStops (09.04): after the stop signal the API
// keeps serving for the shutdown delay with draining set (so /readyz answers 503 and load
// balancers move traffic away), and only then does serve's context end.
func TestNotReadyFirst_ReadinessFailsBeforeTheServerStops(t *testing.T) {
	var draining atomic.Bool
	ctx, stop := context.WithCancel(context.Background())
	serveCtx, cancel := notReadyFirst(ctx, &draining, 300*time.Millisecond)
	defer cancel()
	if draining.Load() {
		t.Fatal("draining before the signal")
	}
	stopped := time.Now()
	stop() // SIGTERM
	deadline := time.Now().Add(time.Second)
	for !draining.Load() && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond) //nolint:forbidigo // bounded poll of an atomic
	}
	if !draining.Load() {
		t.Fatal("not draining after the signal")
	}
	if serveCtx.Err() != nil {
		t.Fatal("serve's context ended at once; want it to last the delay")
	}
	<-serveCtx.Done()
	if d := time.Since(stopped); d < 300*time.Millisecond {
		t.Errorf("serve's context ended %s after the signal, want at least the 300 ms delay", d)
	}
}

// TestNotReadyFirst_ZeroDelayEndsWithTheSignal: the default (0) keeps the earlier behavior.
func TestNotReadyFirst_ZeroDelayEndsWithTheSignal(t *testing.T) {
	var draining atomic.Bool
	ctx, stop := context.WithCancel(context.Background())
	serveCtx, cancel := notReadyFirst(ctx, &draining, 0)
	defer cancel()
	stop()
	select {
	case <-serveCtx.Done():
	case <-time.After(time.Second):
		t.Fatal("serve's context outlived the signal with no delay")
	}
	if !draining.Load() {
		t.Error("draining not set")
	}
}
