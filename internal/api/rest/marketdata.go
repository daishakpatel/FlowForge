package rest

import (
	"context"
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"time"

	"github.com/daishakpatel/flowforge/internal/apperrors"
	"github.com/daishakpatel/flowforge/internal/logging"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/monitor"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
)

// MarketData is what the /marketdata routes read (task 05.09); *monitor.Service implements it.
// Without one, every market-data route answers 503.
type MarketData interface {
	OHLCV(ctx context.Context, q monitor.OHLCVQuery) ([]monitor.Window, error)
	Symbols(ctx context.Context, limit int) ([]monitor.Symbol, error)
	Freshness(ctx context.Context) (monitor.Freshness, error)
	Lag(ctx context.Context) (monitor.Lag, error)
	Pipeline(ctx context.Context) (monitor.Pipeline, []error)
}

// MarketQuality runs the data-quality check for GET /api/v1/marketdata/quality (07.02);
// *monitor.Service implements it. A MarketData without it answers that route 503.
type MarketQuality interface {
	Quality(ctx context.Context, symbol string, size domain.WindowSize, from, to time.Time) (quality.Report, error)
}

// mdLimits bound a market-data route: rows per page, the time range, and freshness's top-N.
type mdLimits struct {
	maxRows, defaultRows int
	maxRange             time.Duration
	maxTop, defaultTop   int
}

var (
	// publicMD are the /api/v1 limits (task 05.09: at most 1000 rows and 7 days).
	publicMD = mdLimits{maxRows: 1000, defaultRows: 500, maxRange: 7 * 24 * time.Hour, maxTop: 100, defaultTop: 20}
	// internalMD are the tighter /internal/v1 limits for the AI tools.
	internalMD = mdLimits{maxRows: 200, defaultRows: 100, maxRange: 24 * time.Hour, maxTop: 20, defaultTop: 10}
)

// mdRetryAfter is the Retry-After of a 503: about the monitor's cache lifetime.
const mdRetryAfter = 2 * time.Second

// mdUnavailable logs a source failure once and returns the client-safe 503; nil stays nil.
func mdUnavailable(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	logging.FromContext(ctx).WarnContext(ctx, "market data source unavailable", logging.Err(err))
	return apperrors.Unavailable("market data is unavailable", mdRetryAfter, err)
}

func (h *handlers) marketData(w http.ResponseWriter, r *http.Request) bool {
	if h.md == nil {
		writeError(w, r, apperrors.Unavailable("market data is not configured", mdRetryAfter, nil))
		return false
	}
	return true
}

// mdOHLCV serves GET …/marketdata/ohlcv?symbol&window&from&to&limit&cursor: one symbol's windows,
// oldest first, at most l.maxRows a page over at most l.maxRange.
func (h *handlers) mdOHLCV(l mdLimits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.marketData(w, r) {
			return
		}
		q, err := ohlcvQuery(r, h.clock.Now(), l)
		if err != nil {
			writeError(w, r, err)
			return
		}
		rows, next, err := h.ohlcvPage(r.Context(), q)
		if err != nil {
			writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, newList(rows, next))
	}
}

// ohlcvPage reads one page of windows and the cursor of the next ("" on the last).
func (h *handlers) ohlcvPage(ctx context.Context, q monitor.OHLCVQuery) ([]monitor.Window, string, error) {
	want := q.Limit
	q.Limit++ // one more tells whether there is a next page
	rows, err := h.md.OHLCV(ctx, q)
	if err != nil {
		return nil, "", mdUnavailable(ctx, err)
	}
	next := ""
	if len(rows) > want {
		rows = rows[:want]
		next = base64.RawURLEncoding.EncodeToString([]byte(rows[want-1].WindowStart.Format(time.RFC3339Nano)))
	}
	return rows, next, nil
}

// ohlcvQuery validates the query parameters (00C §10.4): a normalized symbol, 1m or 5m,
// RFC 3339 bounds (default: the last hour), a non-empty range within l.maxRange, and a limit
// clamped to l.maxRows. A cursor resumes after its window.
func ohlcvQuery(r *http.Request, now time.Time, l mdLimits) (monitor.OHLCVQuery, error) {
	v := r.URL.Query()
	q := monitor.OHLCVQuery{Symbol: v.Get("symbol"), Size: domain.WindowSize(v.Get("window")), To: now, Limit: l.defaultRows}
	if !domain.ValidSymbol(q.Symbol) {
		return q, apperrors.InvalidArgument("symbol must be an upper-case ticker such as ACME or BRK.B")
	}
	if q.Size == "" {
		q.Size = domain.Window1m
	}
	if q.Size != domain.Window1m && q.Size != domain.Window5m {
		return q, apperrors.InvalidArgument("window must be 1m or 5m")
	}
	var err error
	if s := v.Get("to"); s != "" {
		if q.To, err = time.Parse(time.RFC3339, s); err != nil {
			return q, apperrors.InvalidArgument("to must be an RFC 3339 time")
		}
	}
	q.From = q.To.Add(-time.Hour)
	if s := v.Get("from"); s != "" {
		if q.From, err = time.Parse(time.RFC3339, s); err != nil {
			return q, apperrors.InvalidArgument("from must be an RFC 3339 time")
		}
	}
	if !q.To.After(q.From) || q.To.Sub(q.From) > l.maxRange {
		return q, apperrors.InvalidArgument("from must be before to, at most " + l.maxRange.String() + " apart")
	}
	if s := v.Get("limit"); s != "" {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 {
			return q, apperrors.InvalidArgument("limit must be a positive integer")
		}
		q.Limit = min(n, l.maxRows)
	}
	if c := v.Get("cursor"); c != "" {
		raw, err := base64.RawURLEncoding.DecodeString(c)
		after, perr := time.Parse(time.RFC3339Nano, string(raw))
		if err != nil || perr != nil || after.Before(q.From) || !after.Before(q.To) {
			return q, apperrors.InvalidArgument("cursor is not valid for this query")
		}
		q.From = after.Add(time.Nanosecond)
	}
	q.From, q.To = q.From.UTC(), q.To.UTC()
	return q, nil
}

// mdSymbols serves GET …/marketdata/symbols: the symbols with a window in the last 7 days.
func (h *handlers) mdSymbols(l mdLimits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.marketData(w, r) {
			return
		}
		syms, err := h.md.Symbols(r.Context(), l.maxRows)
		if err != nil {
			writeError(w, r, mdUnavailable(r.Context(), err))
			return
		}
		writeJSON(w, http.StatusOK, newList(syms, ""))
	}
}

// mdFreshness serves GET …/marketdata/freshness?top=N: overall freshness and the N stalest symbols.
func (h *handlers) mdFreshness(l mdLimits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.marketData(w, r) {
			return
		}
		top, err := topParam(r, l)
		if err != nil {
			writeError(w, r, err)
			return
		}
		f, err := h.freshness(r.Context(), top)
		if err != nil {
			writeError(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, f)
	}
}

// freshness reads overall freshness with the top stalest symbols.
func (h *handlers) freshness(ctx context.Context, top int) (monitor.Freshness, error) {
	f, err := h.md.Freshness(ctx)
	if err != nil {
		return f, mdUnavailable(ctx, err)
	}
	f.Symbols = f.Symbols[:min(top, len(f.Symbols))]
	return f, nil
}

// mdLag serves GET …/marketdata/lag: the live group's lag per partition.
func (h *handlers) mdLag(w http.ResponseWriter, r *http.Request) {
	if !h.marketData(w, r) {
		return
	}
	l, err := h.md.Lag(r.Context())
	if err != nil {
		writeError(w, r, mdUnavailable(r.Context(), err))
		return
	}
	writeJSON(w, http.StatusOK, l)
}

// mdPipeline serves GET …/marketdata/pipeline: lag, the processor's counters, rates and DB-write
// p95. A part whose source is down is null, so the view answers while Kafka or the processor is.
func (h *handlers) mdPipeline(w http.ResponseWriter, r *http.Request) {
	if !h.marketData(w, r) {
		return
	}
	p, errs := h.md.Pipeline(r.Context())
	logPipelineErrors(r.Context(), errs)
	writeJSON(w, http.StatusOK, p)
}

// mdQuality serves GET /api/v1/marketdata/quality?symbol&window&from&to: the quality check on one
// symbol's windows, the last hour by default, with the OHLCV route's parameter rules.
func (h *handlers) mdQuality(l mdLimits) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if !h.marketData(w, r) {
			return
		}
		mq, ok := h.md.(MarketQuality)
		if !ok {
			writeError(w, r, apperrors.Unavailable("the quality check is not configured", mdRetryAfter, nil))
			return
		}
		// ohlcvQuery also takes the OHLCV paging parameters; here a cursor would shrink the range.
		if v := r.URL.Query(); v.Has("cursor") || v.Has("limit") {
			writeError(w, r, apperrors.InvalidArgument("the quality check takes symbol, window, from and to only"))
			return
		}
		q, err := ohlcvQuery(r, h.clock.Now(), l)
		if err != nil {
			writeError(w, r, err)
			return
		}
		rep, err := mq.Quality(r.Context(), q.Symbol, q.Size, q.From, q.To)
		if errors.Is(err, quality.ErrInvalidSpec) {
			writeError(w, r, apperrors.InvalidArgument(err.Error()))
			return
		}
		if err != nil {
			writeError(w, r, mdUnavailable(r.Context(), err))
			return
		}
		if rep.Findings == nil {
			rep.Findings = []quality.Finding{} // the schema's findings is an array, never null
		}
		writeJSON(w, http.StatusOK, rep)
	}
}

func logPipelineErrors(ctx context.Context, errs []error) {
	if err := errors.Join(errs...); err != nil {
		logging.FromContext(ctx).WarnContext(ctx, "market data pipeline: source unavailable", logging.Err(err))
	}
}
