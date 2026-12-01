package aggregator

import (
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// CascadeDepth is how many later windows a changed final close can reach with the default
// indicators: the longest history one reads (volatility and anomaly: 20 windows). A change
// recomputes at most this many, or the configured history length if that is longer.
const CascadeDepth = max(domain.DefaultMAWindows, domain.DefaultVolatilityWindows, domain.DefaultAnomalyWindow)

// Indicators configures the window indicators (00E §12). Zero fields take the domain defaults.
type Indicators struct {
	MAWindows         int                  // moving average of the last n closes, this window's included
	VolatilityWindows int                  // volatility of the last n closes, this window's included
	Anomaly           domain.AnomalyParams // this close against the previous closes
}

func (ind Indicators) withDefaults() Indicators {
	if ind.MAWindows == 0 {
		ind.MAWindows = domain.DefaultMAWindows
	}
	if ind.VolatilityWindows == 0 {
		ind.VolatilityWindows = domain.DefaultVolatilityWindows
	}
	if ind.Anomaly == (domain.AnomalyParams{}) {
		ind.Anomaly = domain.DefaultAnomalyParams()
	}
	return ind
}

// historyLen is how many previous final closes the indicators need.
func (ind Indicators) historyLen() int {
	return max(ind.MAWindows-1, ind.VolatilityWindows-1, ind.Anomaly.Window)
}

// apply computes the indicators of a window closing at last, after history (the closes of the
// preceding final windows, oldest first). Gaps (minutes without ticks) are skipped, not filled.
func (ind Indicators) apply(history []decimal.Decimal, last decimal.Decimal) (ma *decimal.Decimal, vol *float64, anomaly bool) {
	closes := append(append(make([]decimal.Decimal, 0, len(history)+1), history...), last)
	if v, ok := domain.MovingAverage(closes, ind.MAWindows); ok {
		ma = &v
	}
	if v, ok := domain.Volatility(closes, ind.VolatilityWindows); ok {
		vol = &v
	}
	_, anomaly, _ = domain.DetectAnomaly(history, last, ind.Anomaly)
	return ma, vol, anomaly
}
