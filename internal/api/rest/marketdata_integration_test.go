//go:build integration

package rest

import (
	"errors"
	"testing"

	"github.com/daishakpatel/flowforge/internal/api/auth"
)

// exerciseMarketData produces every documented response of the /marketdata routes for
// TestContract_API (task 05.09 §8): 200 for viewers (and ai-readonly on /internal/v1), 400 on
// bad parameters, 503 when the source is down, and each role kept to its own routes. The
// 401/403/429 of every route come from TestContract_API's own loop.
func exerciseMarketData(t *testing.T, c *contract, e *apiEnv) {
	t.Helper()
	md := e.deps.MarketData.(*fakeMarketData)
	viewer, ai := e.bearer(auth.RoleViewer), e.bearer(auth.RoleAIReadonly)
	for _, prefix := range []string{"/api/v1", "/internal/v1"} {
		who := viewer
		if prefix == "/internal/v1" {
			who = ai
		}
		for _, p := range []string{"/marketdata/ohlcv?symbol=ACME&limit=5", "/marketdata/symbols", "/marketdata/freshness?top=2",
			"/marketdata/lag", "/marketdata/pipeline"} {
			want(t, c.do(t, e.raw, "GET", prefix+p, nil, who...).Code, 200, prefix+p)
		}
		for _, p := range []string{"/marketdata/ohlcv?symbol=acme", "/marketdata/freshness?top=0"} {
			want(t, c.do(t, e.raw, "GET", prefix+p, nil, who...).Code, 400, prefix+p)
		}
		md.setErr(errors.New("timescale down"))
		for _, p := range []string{"/marketdata/ohlcv?symbol=ACME", "/marketdata/symbols", "/marketdata/freshness", "/marketdata/lag"} {
			want(t, c.do(t, e.raw, "GET", prefix+p, nil, who...).Code, 503, prefix+p+" with its source down")
		}
		md.setErr(nil)
	}
	// A viewer cannot use the AI tools' routes, nor ai-readonly the dashboard's (ADR-015).
	want(t, c.do(t, e.raw, "GET", "/internal/v1/marketdata/lag", nil, viewer...).Code, 403, "viewer on /internal/v1")
	want(t, c.do(t, e.raw, "GET", "/api/v1/marketdata/lag", nil, ai...).Code, 403, "ai-readonly on /api/v1")
	// The pipeline view answers with null parts while its sources are down; an internal range over
	// 24 h is refused.
	md.setErr(errors.New("kafka down"))
	want(t, c.do(t, e.raw, "GET", "/api/v1/marketdata/pipeline", nil, viewer...).Code, 200, "pipeline with sources down")
	md.setErr(nil)
	want(t, c.do(t, e.raw, "GET", "/internal/v1/marketdata/ohlcv?symbol=ACME&from=2026-11-08T00:00:00Z&to=2026-11-10T00:00:00Z", nil, ai...).Code,
		400, "internal 2-day range")
	// No market-data source configured: even the pipeline view is 503.
	none := e.routerWith(t, func(d *Deps) { d.MarketData = nil })
	want(t, c.do(t, none, "GET", "/api/v1/marketdata/pipeline", nil, viewer...).Code, 503, "pipeline, nothing configured")
	want(t, c.do(t, none, "GET", "/internal/v1/marketdata/pipeline", nil, ai...).Code, 503, "internal pipeline, nothing configured")
	// TestContract_API's 401/403/429 loop covers /api/v1 only; the internal routes get theirs here.
	limited := e.routerWith(t, func(d *Deps) { d.RateLimitRPS = 0.001 })
	for _, p := range []string{"ohlcv?symbol=ACME", "symbols", "freshness", "lag", "pipeline"} {
		path := "/internal/v1/marketdata/" + p
		want(t, c.do(t, e.raw, "GET", path, nil).Code, 401, path+" without a key")
		want(t, c.do(t, e.raw, "GET", path, nil, e.bearer(auth.RoleWorker)...).Code, 403, path+" as worker")
		want(t, c.do(t, limited, "GET", path, nil, ai...).Code, 429, path+" rate limited")
	}
}
