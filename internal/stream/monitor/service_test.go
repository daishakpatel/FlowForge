package monitor

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// statsServer serves samples in turn on the processor's /stats (the last one repeats) and counts
// the requests.
func statsServer(t *testing.T, samples ...processor.Stats) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var n atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		i := min(int(n.Add(1))-1, len(samples)-1)
		_ = json.NewEncoder(w).Encode(samples[i])
	}))
	t.Cleanup(srv.Close)
	return srv, &n
}

// TestService_PipelineReadsTheProcessorStats (05.09, 10.01): the pipeline view carries the
// processor's /stats, cached for CacheTTL; rates and the DB-write p95 appear once a second sample
// exists and cover the interval between the two; without Kafka the lag part is nil and its error is
// ErrUnavailable, and the rest of the view is still served.
func TestService_PipelineReadsTheProcessorStats(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	srv, requests := statsServer(t, stats(1000, 10, 0, 50, 90, 100), stats(1200, 30, 4, 50, 140, 200))
	clk := clock.NewFake(now)
	s := NewService(Config{StatsURL: srv.URL}, Deps{HTTP: srv.Client(), Clock: clk})

	p, errs := s.Pipeline(ctx)
	if p.Lag != nil || len(errs) != 1 || !errors.Is(errs[0], ErrUnavailable) {
		t.Fatalf("no Kafka: lag %v, errors %v; want no lag and one ErrUnavailable", p.Lag, errs)
	}
	if p.Stats == nil || p.Stats.Inserted != 1000 || !p.FetchedAt.Equal(now) {
		t.Fatalf("first view %+v; want the first sample, fetched now", p)
	}
	if p.Rates != nil || p.DBWriteP95Seconds != nil {
		t.Fatalf("rates %v from a single sample; want none", p.Rates)
	}

	clk.Advance(time.Second) // within the TTL: the cached sample, no new request, still no rates
	if p, _ = s.Pipeline(ctx); requests.Load() != 1 || p.Rates != nil {
		t.Fatalf("within the TTL: %d requests, rates %v; want 1 and none", requests.Load(), p.Rates)
	}

	clk.Advance(3 * time.Second) // 4 s after the first sample
	p, _ = s.Pipeline(ctx)
	if requests.Load() != 2 || p.Stats.Inserted != 1200 {
		t.Fatalf("after the TTL: %d requests, stats %+v; want a second sample", requests.Load(), p.Stats)
	}
	if p.Rates == nil || p.Rates.InsertedPerSecond != 50 || p.Rates.IntervalSeconds != 4 || p.DBWriteP95Seconds == nil {
		t.Fatalf("rates %+v p95 %v; want 50 inserted/s over 4 s and a p95", p.Rates, p.DBWriteP95Seconds)
	}
}

// TestService_PipelineWithoutProcessorStats (05.09, 10.01): a stats source that is not configured,
// answers an error status or sends something undecodable leaves Stats nil and says why.
func TestService_PipelineWithoutProcessorStats(t *testing.T) {
	t.Parallel()
	failing := func(status int, body string) *httptest.Server {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}))
		t.Cleanup(srv.Close)
		return srv
	}
	down, garbled := failing(http.StatusServiceUnavailable, ""), failing(http.StatusOK, "{")
	for _, c := range []struct {
		name        string
		url         string
		client      *http.Client
		unavailable bool
		mention     string
	}{
		{"no URL", "", http.DefaultClient, true, "no processor stats URL"},
		{"no HTTP client", "http://127.0.0.1:1/stats", nil, true, "no processor stats URL"},
		{"HTTP 503", down.URL, down.Client(), true, "HTTP 503"},
		{"undecodable", garbled.URL, garbled.Client(), false, "decode"},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			s := NewService(Config{StatsURL: c.url}, Deps{HTTP: c.client, Clock: clock.NewFake(now)})
			p, errs := s.Pipeline(context.Background())
			if p.Stats != nil || p.Rates != nil || len(errs) != 2 { // the lag's (no Kafka) and the stats'
				t.Fatalf("view %+v, errors %v; want no stats and two errors", p, errs)
			}
			err := errs[1]
			if errors.Is(err, ErrUnavailable) != c.unavailable || !strings.Contains(err.Error(), c.mention) {
				t.Errorf("error %q; want ErrUnavailable=%v mentioning %q", err, c.unavailable, c.mention)
			}
		})
	}
}
