// Package quality is the market-data quality check (task 05.09, FR-KAFKA-14) that the
// market-data-quality-check workflow task (05.10) runs: given the stored windows, the latest tick
// of each symbol and the pipeline's counters, Check reports completeness, gaps, staleness,
// anomalies and the DLQ and duplicate ratios as findings with a severity. Check is pure; Load
// reads its inputs from TimescaleDB. docs/api/marketdata.md.
package quality

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Severity orders findings; a critical finding fails the check.
type Severity string

// The severities, most severe first.
const (
	SeverityCritical Severity = "critical"
	SeverityWarning  Severity = "warning"
	SeverityInfo     Severity = "info"
)

// Kind names what a finding is about.
type Kind string

// The finding kinds.
const (
	KindCompleteness   Kind = "completeness"    // present / expected windows, over all symbols
	KindGap            Kind = "gap"             // a run of missing windows of one symbol
	KindStaleness      Kind = "staleness"       // a symbol's latest tick is too old
	KindAnomalies      Kind = "anomalies"       // windows of one symbol flagged anomalous
	KindDLQRatio       Kind = "dlq_ratio"       // records sent to the DLQ / records read
	KindDuplicateRatio Kind = "duplicate_ratio" // duplicate ticks / ticks read
)

// Thresholds tune the check.
type Thresholds struct {
	MinCompleteness   float64       // below: critical
	MinGapWindows     int           // a run of at least this many missing windows is a gap (warning)
	MaxStaleness      time.Duration // a symbol's latest tick older than this, in trading hours: critical
	MaxAnomalies      int           // more anomalous windows for a symbol: info
	MaxDLQRatio       float64       // above: critical
	MaxDuplicateRatio float64       // above: warning
}

// DefaultThresholds are the thresholds the workflow task uses unless told otherwise.
func DefaultThresholds() Thresholds {
	return Thresholds{MinCompleteness: 0.8, MinGapWindows: 2, MaxStaleness: 5 * time.Minute,
		MaxAnomalies: 0, MaxDLQRatio: 0.01, MaxDuplicateRatio: 0.05}
}

// TradingHours bounds which windows are expected: those starting on Days (empty: every day)
// within [Open, Close) of the UTC day. Open = Close = 0 means all day.
type TradingHours struct {
	Days        []time.Weekday
	Open, Close time.Duration // since midnight UTC
}

func (h TradingHours) contains(at time.Time) bool {
	at = at.UTC()
	if len(h.Days) > 0 && !slices.Contains(h.Days, at.Weekday()) {
		return false
	}
	if h.Open == 0 && h.Close == 0 {
		return true
	}
	since := at.Sub(at.Truncate(24 * time.Hour))
	return since >= h.Open && since < h.Close
}

// maxRange bounds a check's time range, like the API's (7 days); maxSymbols its symbols.
const (
	maxRange   = 7 * 24 * time.Hour
	maxSymbols = 50
)

// Spec is what to check: the windows of Size of Symbols in [From, To), as of Now.
type Spec struct {
	Symbols    []string
	Size       domain.WindowSize
	From, To   time.Time
	Now        time.Time
	Hours      TradingHours
	Thresholds Thresholds
}

// ErrInvalidSpec wraps every Validate error.
var ErrInvalidSpec = errors.New("invalid quality check spec")

// Validate checks s is complete and bounded.
func (s Spec) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidSpec, fmt.Sprintf(format, a...))
	}
	if len(s.Symbols) == 0 || len(s.Symbols) > maxSymbols {
		return bad("1 to %d symbols", maxSymbols) // Load's window limit is sized for this many
	}
	for _, sym := range s.Symbols {
		if !domain.ValidSymbol(sym) {
			return bad("symbol %q is not a normalized symbol", sym)
		}
	}
	if !slices.Contains(domain.WindowSizes(), s.Size) {
		return bad("window size %q (1m or 5m)", s.Size)
	}
	if !s.To.After(s.From) || s.To.Sub(s.From) > maxRange {
		return bad("the range must be non-empty and at most %s", maxRange)
	}
	if h := s.Hours; (h.Open != 0 || h.Close != 0) && (h.Open < 0 || h.Close <= h.Open || h.Close > 24*time.Hour) {
		return bad("trading hours [%s, %s) must be within one day", h.Open, h.Close)
	}
	t := s.Thresholds
	for _, r := range []float64{t.MinCompleteness, t.MaxDLQRatio, t.MaxDuplicateRatio} {
		if r < 0 || r > 1 {
			return bad("ratio thresholds must be in [0, 1]")
		}
	}
	return nil
}

// Window is one stored window of a symbol.
type Window struct {
	Start   time.Time
	Count   int // ticks in it; 0 counts as missing
	Anomaly bool
}

// Counts are the pipeline's counters over the checked period (the caller takes them from the
// processor's /stats); nil skips the DLQ and duplicate ratios.
type Counts struct {
	Ingested, Duplicates, DLQ int64 // new ticks stored, duplicate ticks, records sent to the DLQ
}

// Inputs are what Check reads.
type Inputs struct {
	Windows map[string][]Window  // per symbol
	Latest  map[string]time.Time // each symbol's latest tick; missing: none
	Counts  *Counts
}

// Finding is one problem found.
type Finding struct {
	Kind      Kind       `json:"kind"`
	Severity  Severity   `json:"severity"`
	Symbol    string     `json:"symbol,omitempty"` // "" for the whole feed
	Message   string     `json:"message"`
	Value     float64    `json:"value"`          // the measured value (windows, seconds, ratio, count)
	Threshold float64    `json:"threshold"`      // the limit it broke
	From      *time.Time `json:"from,omitempty"` // a gap's first missing window
	To        *time.Time `json:"to,omitempty"`   // the end of a gap's last missing window
}

// Report is Check's result. Passed is false when any finding is critical.
type Report struct {
	Passed       bool      `json:"passed"`
	Expected     int       `json:"expected_windows"`
	Present      int       `json:"present_windows"`
	Completeness float64   `json:"completeness"` // 1 when no window is expected
	Findings     []Finding `json:"findings"`     // most severe first, then by kind and symbol
}

// Check evaluates in against s. It does no I/O, so it is deterministic in its inputs.
func Check(s Spec, in Inputs) Report {
	var r Report
	for _, sym := range s.Symbols {
		exp, present, missing := expected(s, in.Windows[sym])
		r.Expected += exp
		r.Present += present
		r.Findings = append(r.Findings, gaps(s, sym, missing)...)
		r.Findings = append(r.Findings, staleness(s, sym, in.Latest)...)
		r.Findings = append(r.Findings, anomalies(s, sym, in.Windows[sym])...)
	}
	r.Completeness = 1
	if r.Expected > 0 {
		r.Completeness = float64(r.Present) / float64(r.Expected)
	}
	if r.Completeness < s.Thresholds.MinCompleteness {
		r.Findings = append(r.Findings, Finding{Kind: KindCompleteness, Severity: SeverityCritical, Value: r.Completeness,
			Threshold: s.Thresholds.MinCompleteness, Message: fmt.Sprintf("%d of %d expected windows present", r.Present, r.Expected)})
	}
	r.Findings = append(r.Findings, ratios(s, in.Counts)...)
	rank := map[Severity]int{SeverityCritical: 0, SeverityWarning: 1, SeverityInfo: 2}
	slices.SortStableFunc(r.Findings, func(a, b Finding) int {
		return cmp.Or(cmp.Compare(rank[a.Severity], rank[b.Severity]), cmp.Compare(a.Kind, b.Kind), cmp.Compare(a.Symbol, b.Symbol))
	})
	r.Passed = !slices.ContainsFunc(r.Findings, func(f Finding) bool { return f.Severity == SeverityCritical })
	return r
}

// expected counts sym's expected windows and those present, and returns the missing ones' starts.
func expected(s Spec, ws []Window) (exp, present int, missing []time.Time) {
	have := map[time.Time]bool{}
	for _, w := range ws {
		if w.Count > 0 {
			have[w.Start.UTC()] = true
		}
	}
	size := s.Size.Duration()
	for at := s.From.UTC().Truncate(size); at.Before(s.To); at = at.Add(size) {
		if at.Before(s.From) || !s.Hours.contains(at) {
			continue
		}
		exp++
		if have[at] {
			present++
		} else {
			missing = append(missing, at)
		}
	}
	return exp, present, missing
}

// gaps turns runs of consecutive missing windows into findings.
func gaps(s Spec, sym string, missing []time.Time) []Finding {
	size := s.Size.Duration()
	var out []Finding
	for i := 0; i < len(missing); {
		j := i + 1
		for j < len(missing) && missing[j].Equal(missing[j-1].Add(size)) {
			j++
		}
		if n := j - i; n >= max(s.Thresholds.MinGapWindows, 1) {
			from, to := missing[i], missing[j-1].Add(size)
			out = append(out, Finding{Kind: KindGap, Severity: SeverityWarning, Symbol: sym, Value: float64(n),
				Threshold: float64(s.Thresholds.MinGapWindows), From: &from, To: &to,
				Message: fmt.Sprintf("%d consecutive %s windows missing from %s", n, s.Size, from.Format(time.RFC3339))})
		}
		i = j
	}
	return out
}

func staleness(s Spec, sym string, latest map[string]time.Time) []Finding {
	if !s.Hours.contains(s.Now) {
		return nil // a closed market is not stale
	}
	at, ok := latest[sym]
	if ok && s.Now.Sub(at) <= s.Thresholds.MaxStaleness {
		return nil
	}
	f := Finding{Kind: KindStaleness, Severity: SeverityCritical, Symbol: sym, Threshold: s.Thresholds.MaxStaleness.Seconds(), Message: "no tick"}
	if ok {
		f.Value = s.Now.Sub(at).Seconds()
		f.Message = fmt.Sprintf("latest tick %s ago", s.Now.Sub(at).Round(time.Second))
	}
	return []Finding{f}
}

func anomalies(s Spec, sym string, ws []Window) []Finding {
	n := 0
	for _, w := range ws {
		if w.Anomaly && !w.Start.Before(s.From) && w.Start.Before(s.To) {
			n++
		}
	}
	if n <= s.Thresholds.MaxAnomalies {
		return nil
	}
	return []Finding{{Kind: KindAnomalies, Severity: SeverityInfo, Symbol: sym, Value: float64(n),
		Threshold: float64(s.Thresholds.MaxAnomalies), Message: fmt.Sprintf("%d anomalous windows", n)}}
}

func ratios(s Spec, c *Counts) []Finding {
	if c == nil {
		return nil
	}
	read := c.Ingested + c.Duplicates + c.DLQ
	if read == 0 {
		return nil
	}
	var out []Finding
	if r := float64(c.DLQ) / float64(read); r > s.Thresholds.MaxDLQRatio {
		out = append(out, Finding{Kind: KindDLQRatio, Severity: SeverityCritical, Value: r, Threshold: s.Thresholds.MaxDLQRatio,
			Message: fmt.Sprintf("%d of %d records sent to the DLQ", c.DLQ, read)})
	}
	if r := float64(c.Duplicates) / float64(read); r > s.Thresholds.MaxDuplicateRatio {
		out = append(out, Finding{Kind: KindDuplicateRatio, Severity: SeverityWarning, Value: r, Threshold: s.Thresholds.MaxDuplicateRatio,
			Message: fmt.Sprintf("%d of %d records were duplicates", c.Duplicates, read)})
	}
	return out
}
