package rest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/api/auth"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
)

// mdNow is testDeps' fake clock time.
var mdNow = time.Date(2026, 11, 11, 0, 0, 0, 0, time.UTC)

// fakeMarketData serves 30 one-minute ACME windows ending at mdNow; err fails every source.
type fakeMarketData struct {
	mu    sync.Mutex
	err   error
	asked []any // Quality's last arguments
}

func (f *fakeMarketData) fail() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.err
}

func (f *fakeMarketData) setErr(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.err = err
}

func (f *fakeMarketData) OHLCV(_ context.Context, q monitor.OHLCVQuery) ([]monitor.Window, error) {
	if err := f.fail(); err != nil {
		return nil, err
	}
	var out []monitor.Window
	for i := range 30 {
		at := mdNow.Add(time.Duration(i-30) * time.Minute)
		if !at.Before(q.From) && at.Before(q.To) && len(out) < q.Limit {
			ma := "100.5"
			out = append(out, monitor.Window{Symbol: q.Symbol, WindowSize: string(q.Size), WindowStart: at, Open: "100", High: "101",
				Low: "99.5", Close: "100.25", Volume: "10", VWAP: "100.1", EventCount: 4, MovingAvg: &ma, Status: "final", Version: 1})
		}
	}
	return out, nil
}

func (f *fakeMarketData) Symbols(context.Context, int) ([]monitor.Symbol, error) {
	return []monitor.Symbol{{Symbol: "ACME", LatestWindowStart: mdNow.Add(-time.Minute)}}, f.fail()
}

func (f *fakeMarketData) Freshness(context.Context) (monitor.Freshness, error) {
	at, s := mdNow.Add(-2*time.Second), 2.0
	fr := monitor.Freshness{LatestEventTime: &at, Seconds: &s, SymbolCount: 3, FetchedAt: mdNow}
	for i, sym := range []string{"OLD", "MID", "NEW"} {
		fr.Symbols = append(fr.Symbols, monitor.SymbolFreshness{Symbol: sym, LatestEventTime: at, Seconds: float64(30 - 10*i)})
	}
	return fr, f.fail()
}

func (f *fakeMarketData) Lag(context.Context) (monitor.Lag, error) {
	c := int64(90)
	return monitor.Lag{Group: "flowforge-processor", Topic: "market.ticks", Total: 15, FetchedAt: mdNow,
		Partitions: []monitor.PartitionLag{{Partition: 0, EndOffset: 100, CommittedOffset: &c, Lag: 10}, {Partition: 1, EndOffset: 5, Lag: 5}}}, f.fail()
}

func (f *fakeMarketData) Pipeline(ctx context.Context) (monitor.Pipeline, []error) {
	if err := f.fail(); err != nil {
		return monitor.Pipeline{FetchedAt: mdNow}, []error{err}
	}
	l, _ := f.Lag(ctx)
	return monitor.Pipeline{Lag: &l, FetchedAt: mdNow}, nil
}

// The API wires a *monitor.Service in: it must run the quality check, or that route answers 503.
var _ MarketQuality = (*monitor.Service)(nil)

// Quality serves an ACME report with one critical finding; it records the range it was asked for.
func (f *fakeMarketData) Quality(_ context.Context, symbol string, size domain.WindowSize, from, to time.Time) (quality.Report, error) {
	if err := f.fail(); err != nil {
		return quality.Report{}, err
	}
	f.mu.Lock()
	f.asked = []any{symbol, size, from, to}
	f.mu.Unlock()
	return quality.Report{Expected: 60, Present: 30, Completeness: 0.5, Findings: []quality.Finding{{
		Kind: quality.KindCompleteness, Severity: quality.SeverityCritical, Message: "30 of 60 expected windows present",
		Value: 0.5, Threshold: 0.8}}}, nil
}

// TestMarketData_Quality (07.02): the quality check over one symbol's last hour by default, the
// OHLCV route's parameter rules, and 503 when its source is down or market data is not configured.
func TestMarketData_Quality(t *testing.T) {
	t.Parallel()
	c := newContract(t)
	f := &fakeMarketData{}
	h := newMarketRouter(t, f)
	rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/quality?symbol=ACME&window=5m", nil)
	r := mdDecode[quality.Report](t, rec.Body.Bytes())
	if rec.Code != 200 || r.Passed || len(r.Findings) != 1 || r.Findings[0].Kind != quality.KindCompleteness {
		t.Fatalf("quality: %d %s", rec.Code, rec.Body)
	}
	f.mu.Lock()
	asked := f.asked
	f.mu.Unlock()
	if want := []any{"ACME", domain.Window5m, mdNow.Add(-time.Hour), mdNow}; !reflect.DeepEqual(asked, want) {
		t.Errorf("asked %v; want %v (the last hour)", asked, want)
	}
	// The OHLCV route's paging parameters mean nothing here: a cursor would quietly shrink the range.
	for _, q := range []string{"symbol=acme", "symbol=ACME&window=2m", "symbol=ACME&from=2026-01-01T00:00:00Z",
		"symbol=ACME&limit=10", "symbol=ACME&cursor=MjAyNi0xMi0wMVQxMDowMDowMFo"} {
		if rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/quality?"+q, nil); rec.Code != 400 {
			t.Errorf("%s: %d; want 400", q, rec.Code)
		}
	}
	f.setErr(fmt.Errorf("%w: from must be before to", quality.ErrInvalidSpec))
	if rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/quality?symbol=ACME", nil); rec.Code != 400 {
		t.Errorf("spec the check rejects: %d; want 400, not a retryable 503", rec.Code)
	}
	f.setErr(errors.New("timescaledb down"))
	if rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/quality?symbol=ACME", nil); rec.Code != 503 {
		t.Errorf("source down: %d; want 503", rec.Code)
	}
	if rec := c.do(t, newMarketRouter(t, nil), http.MethodGet, "/api/v1/marketdata/quality?symbol=ACME", nil); rec.Code != 503 {
		t.Errorf("no market data configured: %d; want 503", rec.Code)
	}
}

func newMarketRouter(t *testing.T, md MarketData) http.Handler {
	t.Helper()
	d := testDeps(auth.NewStub(true), nil, nil, func(context.Context) error { return nil })
	if md != nil {
		d.MarketData = md
	}
	r, err := NewRouter(d)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func mdDecode[T any](t *testing.T, body []byte) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(body, &v); err != nil {
		t.Fatalf("decode %s: %v", body, err)
	}
	return v
}

// TestOHLCVQuery_ValidatesAndBoundsTheRequest (task 05.09 §8): bad parameters are 400; the range
// is at most 7 days (24 h internally) and the limit is clamped to 1000 (200 internally).
func TestOHLCVQuery_ValidatesAndBoundsTheRequest(t *testing.T) {
	t.Parallel()
	q := func(l mdLimits, raw string) (monitor.OHLCVQuery, error) {
		return ohlcvQuery(httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/x?"+raw, nil), mdNow, l)
	}
	for _, bad := range []string{
		"", "symbol=acme", "symbol=ACME&window=2m", "symbol=ACME&from=yesterday", "symbol=ACME&to=2026-13-01T00:00:00Z",
		"symbol=ACME&from=2026-11-10T00:00:00Z&to=2026-11-10T00:00:00Z", // empty range
		"symbol=ACME&from=2026-11-01T00:00:00Z&to=2026-11-09T00:00:01Z", // over 7 days
		"symbol=ACME&limit=0", "symbol=ACME&limit=x", "symbol=ACME&cursor=bm90IGEgdGltZQ",
	} {
		if _, err := q(publicMD, bad); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if _, err := q(internalMD, "symbol=ACME&from=2026-11-08T00:00:00Z&to=2026-11-10T00:00:00Z"); err == nil {
		t.Error("internal: a 2-day range accepted (limit 24 h)")
	}
	got, err := q(publicMD, "symbol=BRK.B&window=5m&limit=5000")
	if err != nil || got.Limit != 1000 || got.Size != "5m" || !got.To.Equal(mdNow) || !got.From.Equal(mdNow.Add(-time.Hour)) {
		t.Errorf("defaults: %+v, %v; want limit clamped to 1000, the last hour", got, err)
	}
	if got, _ := q(internalMD, "symbol=ACME&limit=5000"); got.Limit != 200 {
		t.Errorf("internal limit %d; want 200", got.Limit)
	}
}

// TestMarketData_OHLCVPagesWithACursor: a full page carries next_cursor; following it resumes
// after the last window, with no overlap.
func TestMarketData_OHLCVPagesWithACursor(t *testing.T) {
	t.Parallel()
	c := newContract(t)
	h := newMarketRouter(t, &fakeMarketData{})
	page := func(path string) listResponse[monitor.Window] {
		rec := c.do(t, h, http.MethodGet, path, nil)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: %d %s", path, rec.Code, rec.Body)
		}
		return mdDecode[listResponse[monitor.Window]](t, rec.Body.Bytes())
	}
	first := page("/api/v1/marketdata/ohlcv?symbol=ACME&limit=20")
	if len(first.Items) != 20 || first.NextCursor == nil {
		t.Fatalf("first page: %d windows, cursor %v; want 20 and a cursor", len(first.Items), first.NextCursor)
	}
	second := page("/api/v1/marketdata/ohlcv?symbol=ACME&limit=20&cursor=" + url.QueryEscape(*first.NextCursor))
	if len(second.Items) != 10 || second.NextCursor != nil || !second.Items[0].WindowStart.After(first.Items[19].WindowStart) {
		t.Fatalf("second page: %d windows, cursor %v; want the 10 after %v and no cursor",
			len(second.Items), second.NextCursor, first.Items[19].WindowStart)
	}
}

// TestMarketData_FreshnessTopAndSourcesDown: top lists the stalest symbols; a failing source is
// 503 with Retry-After, except for the pipeline view, which answers with null parts.
func TestMarketData_FreshnessTopAndSourcesDown(t *testing.T) {
	t.Parallel()
	c := newContract(t)
	f := &fakeMarketData{}
	h := newMarketRouter(t, f)
	rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/freshness?top=2", nil)
	if fr := mdDecode[monitor.Freshness](t, rec.Body.Bytes()); rec.Code != 200 || len(fr.Symbols) != 2 || fr.Symbols[0].Symbol != "OLD" {
		t.Fatalf("freshness top=2: %d %s", rec.Code, rec.Body)
	}
	if rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/freshness?top=0", nil); rec.Code != 400 {
		t.Errorf("top=0: %d; want 400", rec.Code)
	}
	f.setErr(errors.New("kafka down"))
	for _, p := range []string{"ohlcv?symbol=ACME", "symbols", "freshness", "lag"} {
		rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/"+p, nil)
		if rec.Code != 503 || rec.Header().Get("Retry-After") == "" {
			t.Errorf("%s with its source down: %d (Retry-After %q); want 503 with Retry-After", p, rec.Code, rec.Header().Get("Retry-After"))
		}
	}
	if rec := c.do(t, h, http.MethodGet, "/api/v1/marketdata/pipeline", nil); rec.Code != 200 {
		t.Errorf("pipeline with its sources down: %d; want 200 with null parts", rec.Code)
	}
	if rec := c.do(t, newMarketRouter(t, nil), http.MethodGet, "/api/v1/marketdata/lag", nil); rec.Code != 503 {
		t.Errorf("no market data configured: %d; want 503", rec.Code)
	}
}
