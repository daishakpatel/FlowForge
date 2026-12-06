package monitor

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgtype"
	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
)

// Service defaults.
const (
	CacheTTL       = 2 * time.Second    // task 05.09: protects Kafka and the database
	sourceTimeout  = 2 * time.Second    // each source read
	symbolLookback = 7 * 24 * time.Hour // Symbols lists those with a window this recent
	maxStatsBytes  = 1 << 20
)

// Config is where the sources are.
type Config struct {
	Group    string // the live consumer group (FF_STREAM_GROUP)
	Topic    string // market.ticks
	StatsURL string // the processor's /stats; "" disables it
}

// Deps are the sources; Admin and HTTP may be nil (that part is then unavailable).
type Deps struct {
	DB    mdsqlc.DBTX // TimescaleDB, read-only
	Admin *kadm.Client
	HTTP  *http.Client
	Clock clock.Clock
}

// Service serves the /marketdata reads (task 05.09). Lag, freshness and the processor's stats are
// cached for CacheTTL. Safe for concurrent use.
type Service struct {
	cfg   Config
	d     Deps
	lag   cached[Lag]
	fresh cached[Freshness]
	stats cached[sample]

	mu         sync.Mutex
	prev, last *sample // the two latest /stats samples, for rates (under mu)
}

type sample struct {
	stats processor.Stats
	at    time.Time
}

// NewService returns a Service.
func NewService(cfg Config, d Deps) *Service {
	s := &Service{cfg: cfg, d: d}
	s.lag.ttl, s.fresh.ttl, s.stats.ttl = CacheTTL, CacheTTL, CacheTTL
	return s
}

// Lag returns the live group's lag, or ErrUnavailable without Kafka.
func (s *Service) Lag(ctx context.Context) (Lag, error) {
	if s.d.Admin == nil {
		return Lag{}, fmt.Errorf("%w: no Kafka configured", ErrUnavailable)
	}
	return s.lag.get(ctx, s.d.Clock.Now(), func(ctx context.Context) (Lag, error) {
		ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
		defer cancel()
		return ReadLag(ctx, s.d.Admin, s.cfg.Group, s.cfg.Topic, s.d.Clock.Now())
	})
}

// Freshness returns data freshness.
func (s *Service) Freshness(ctx context.Context) (Freshness, error) {
	return s.fresh.get(ctx, s.d.Clock.Now(), func(ctx context.Context) (Freshness, error) {
		ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
		defer cancel()
		return ReadFreshness(ctx, s.d.DB, s.d.Clock.Now())
	})
}

// Pipeline returns the pipeline view; a part whose source fails is nil (the errors are returned
// for logging, the view is always usable).
func (s *Service) Pipeline(ctx context.Context) (Pipeline, []error) {
	p := Pipeline{FetchedAt: s.d.Clock.Now()}
	var errs []error
	if l, err := s.Lag(ctx); err == nil {
		p.Lag = &l
	} else {
		errs = append(errs, err)
	}
	cur, err := s.stats.get(ctx, s.d.Clock.Now(), s.fetchStats)
	if err != nil {
		return p, append(errs, err)
	}
	p.Stats = &cur.stats
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.last == nil || !s.last.at.Equal(cur.at) { // a new sample
		s.prev, s.last = s.last, &cur
	}
	if s.prev != nil {
		r := rates(s.prev.stats, s.last.stats, s.last.at.Sub(s.prev.at))
		p.Rates, p.DBWriteP95Seconds = &r, p95(s.prev.stats.DBWrite, s.last.stats.DBWrite)
	}
	return p, errs
}

func (s *Service) fetchStats(ctx context.Context) (sample, error) {
	if s.cfg.StatsURL == "" || s.d.HTTP == nil {
		return sample{}, fmt.Errorf("%w: no processor stats URL", ErrUnavailable)
	}
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.cfg.StatsURL, nil)
	if err != nil {
		return sample{}, fmt.Errorf("processor stats: %w", err)
	}
	resp, err := s.d.HTTP.Do(req)
	if err != nil {
		return sample{}, fmt.Errorf("%w: processor stats: %w", ErrUnavailable, err)
	}
	defer func() { _ = resp.Body.Close() }() // read-only body
	if resp.StatusCode != http.StatusOK {
		return sample{}, fmt.Errorf("%w: processor stats: HTTP %d", ErrUnavailable, resp.StatusCode)
	}
	var st processor.Stats
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxStatsBytes)).Decode(&st); err != nil {
		return sample{}, fmt.Errorf("processor stats: decode: %w", err)
	}
	return sample{stats: st, at: s.d.Clock.Now()}, nil
}

// Window is one aggregate window as the API returns it; prices are exact decimal strings.
type Window struct {
	Symbol      string    `json:"symbol"`
	WindowSize  string    `json:"window_size"`
	WindowStart time.Time `json:"window_start"`
	Open        string    `json:"open"`
	High        string    `json:"high"`
	Low         string    `json:"low"`
	Close       string    `json:"close"`
	Volume      string    `json:"volume"`
	VWAP        string    `json:"vwap"`
	EventCount  int       `json:"event_count"`
	MovingAvg   *string   `json:"moving_avg"`
	Volatility  *float64  `json:"volatility"`
	Anomaly     bool      `json:"anomaly"`
	Status      string    `json:"status"`
	Version     int64     `json:"version"`
}

// OHLCVQuery selects windows; the caller validates it.
type OHLCVQuery struct {
	Symbol   string
	Size     domain.WindowSize
	From, To time.Time
	Limit    int
}

// OHLCV returns q's windows, oldest first.
func (s *Service) OHLCV(ctx context.Context, q OHLCVQuery) ([]Window, error) {
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	rows, err := mdsqlc.New(s.d.DB).ListAggregates(ctx, mdsqlc.ListAggregatesParams{
		Symbol: q.Symbol, WindowSize: string(q.Size), Lim: int32(min(q.Limit, maxSymbols)), //nolint:gosec // G115: bounded
		FromTime: pgtype.Timestamptz{Time: ceilMicro(q.From), Valid: true}, ToTime: pgtype.Timestamptz{Time: ceilMicro(q.To), Valid: true},
	})
	if err != nil {
		return nil, fmt.Errorf("ohlcv: %w", err)
	}
	out := make([]Window, len(rows))
	for i, r := range rows {
		out[i] = Window{Symbol: r.Symbol, WindowSize: r.WindowSize, WindowStart: r.WindowStart.Time.UTC(),
			Open: decimal(r.Open), High: decimal(r.High), Low: decimal(r.Low), Close: decimal(r.Close), Volume: decimal(r.Volume),
			VWAP: decimal(r.Vwap), EventCount: int(r.EventCount), Anomaly: r.Anomaly, Status: r.Status, Version: r.Version}
		if r.MovingAvg.Valid {
			v := decimal(r.MovingAvg)
			out[i].MovingAvg = &v
		}
		if r.Volatility.Valid {
			out[i].Volatility = &r.Volatility.Float64
		}
	}
	return out, nil
}

// ceilMicro rounds t up to PostgreSQL's microsecond, which pgx would otherwise truncate to:
// a bound a nanosecond past a window (the API's cursor) must still exclude it.
func ceilMicro(t time.Time) time.Time {
	if r := t.Truncate(time.Microsecond); !r.Equal(t) {
		return r.Add(time.Microsecond)
	}
	return t
}

func decimal(n pgtype.Numeric) string {
	v, err := n.Value()
	if s, ok := v.(string); ok && err == nil {
		return s
	}
	return ""
}

// Symbol is a symbol with recent windows.
type Symbol struct {
	Symbol            string    `json:"symbol"`
	LatestWindowStart time.Time `json:"latest_window_start"`
}

// Symbols lists the symbols with a 1m window in the last 7 days, at most limit, by name.
func (s *Service) Symbols(ctx context.Context, limit int) ([]Symbol, error) {
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	rows, err := mdsqlc.New(s.d.DB).ListSymbols(ctx, mdsqlc.ListSymbolsParams{
		Since: pgtype.Timestamptz{Time: s.d.Clock.Now().Add(-symbolLookback), Valid: true}, Lim: int32(min(limit, maxSymbols)), //nolint:gosec // G115: bounded
	})
	if err != nil {
		return nil, fmt.Errorf("symbols: %w", err)
	}
	out := make([]Symbol, len(rows))
	for i, r := range rows {
		out[i] = Symbol{Symbol: r.Symbol, LatestWindowStart: r.LatestWindow.Time.UTC()}
	}
	return out, nil
}
