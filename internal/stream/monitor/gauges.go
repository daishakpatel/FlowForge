package monitor

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/obs"
)

// MaxSymbolSeries is the largest symbol universe exported with a symbol label (00E §11.1);
// above it only the overall freshness (symbol="all") is exported.
const MaxSymbolSeries = 50

// Gauges are flowforge_stream_lag{partition} and flowforge_stream_freshness_seconds{symbol}.
type Gauges struct {
	lag, freshness         *prometheus.GaugeVec
	mu                     sync.Mutex
	lagLabels, freshLabels map[string]bool // the series currently exported
}

// NewGauges registers the gauges in reg.
func NewGauges(reg *obs.Registry) (*Gauges, error) {
	lag, err := reg.Gauge(prometheus.GaugeOpts{Name: "flowforge_stream_lag",
		Help: "Records in market.ticks the live group has not committed, per partition."}, "partition")
	if err != nil {
		return nil, fmt.Errorf("monitor gauges: %w", err)
	}
	fresh, err := reg.Gauge(prometheus.GaugeOpts{Name: "flowforge_stream_freshness_seconds",
		Help: `Now minus the latest tick's event time: per symbol while at most 50 are seen, and overall as symbol="all".`}, "symbol")
	if err != nil {
		return nil, fmt.Errorf("monitor gauges: %w", err)
	}
	return &Gauges{lag: lag, freshness: fresh}, nil
}

// Set replaces the gauges' series; a nil part drops its series, so no stale value is exported.
// New values are set before gone series are deleted, so a scrape never sees an empty gauge.
func (g *Gauges) Set(lag *Lag, fresh *Freshness) {
	lags := map[string]float64{}
	if lag != nil {
		for _, p := range lag.Partitions {
			lags[strconv.Itoa(int(p.Partition))] = float64(p.Lag)
		}
	}
	freshs := map[string]float64{}
	if fresh != nil && fresh.Seconds != nil {
		freshs["all"] = *fresh.Seconds
		if fresh.SymbolCount <= MaxSymbolSeries {
			for _, s := range fresh.Symbols {
				freshs[s.Symbol] = s.Seconds
			}
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	g.lagLabels = replace(g.lag, g.lagLabels, lags)
	g.freshLabels = replace(g.freshness, g.freshLabels, freshs)
}

// replace sets values on v, deletes the labels of old not in values, and returns values' labels.
func replace(v *prometheus.GaugeVec, old map[string]bool, values map[string]float64) map[string]bool {
	now := make(map[string]bool, len(values))
	for k, x := range values {
		v.WithLabelValues(k).Set(x)
		now[k] = true
	}
	for k := range old {
		if !now[k] {
			v.DeleteLabelValues(k)
		}
	}
	return now
}

func bounded[T any](ctx context.Context, d time.Duration, read func(context.Context) (T, error)) (T, error) {
	ctx, cancel := context.WithTimeout(ctx, d)
	defer cancel()
	return read(ctx)
}

// Run refreshes g every interval until ctx ends, each read bounded by the interval. A failed
// read drops that part's series and is passed to report.
func (g *Gauges) Run(ctx context.Context, clk clock.Clock, every time.Duration,
	lag func(context.Context) (Lag, error), fresh func(context.Context) (Freshness, error), report func(error)) {
	for ctx.Err() == nil {
		var lp *Lag
		var fp *Freshness
		l, lerr := bounded(ctx, every, lag) // each read its own deadline: a Kafka outage must not drop freshness
		if lerr == nil {
			lp = &l
		}
		f, ferr := bounded(ctx, every, fresh)
		if ferr == nil {
			fp = &f
		}
		if ctx.Err() != nil {
			return
		}
		g.Set(lp, fp)
		for _, err := range []error{lerr, ferr} {
			if err != nil {
				report(err)
			}
		}
		if clk.Sleep(ctx, every) != nil {
			return
		}
	}
}
