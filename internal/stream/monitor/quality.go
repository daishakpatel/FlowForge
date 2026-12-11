package monitor

import (
	"context"
	"fmt"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/quality"
)

// Quality runs the data-quality check (quality.Check, task 05.09) on one symbol's windows of size
// in [from, to), as of now, with the default thresholds and all-day trading hours, for the
// dashboard (07.02). The pipeline's counters are left out (no DLQ or duplicate ratio): /stats is
// cumulative since the processor started, not over the range.
func (s *Service) Quality(ctx context.Context, symbol string, size domain.WindowSize, from, to time.Time) (quality.Report, error) {
	ctx, cancel := context.WithTimeout(ctx, sourceTimeout)
	defer cancel()
	spec := quality.Spec{Symbols: []string{symbol}, Size: size, From: from, To: to, Now: s.d.Clock.Now(),
		Thresholds: quality.DefaultThresholds()}
	in, err := quality.Load(ctx, s.d.DB, spec)
	if err != nil {
		return quality.Report{}, fmt.Errorf("quality: %w", err)
	}
	return quality.Check(spec, in), nil
}
