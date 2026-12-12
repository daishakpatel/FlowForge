package recovery

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/obs"
)

// Metrics are the recovery loop's metrics (00E §11, 08.02). A nil *Metrics records nothing.
type Metrics struct {
	LeaseExpired prometheus.Counter // flowforge_worker_lease_expired_total: workers marked LOST
	Workers      prometheus.Gauge   // flowforge_workers_registered: ACTIVE workers after each pass
}

// NewMetrics registers the recovery metrics on reg.
func NewMetrics(reg *obs.Registry) (*Metrics, error) {
	expired, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_worker_lease_expired_total", Help: "Workers whose lease expired and were marked LOST.",
	})
	if err != nil {
		return nil, fmt.Errorf("register recovery metrics: %w", err)
	}
	workers, err := reg.Gauge(prometheus.GaugeOpts{
		Name: "flowforge_workers_registered", Help: "ACTIVE workers, read by the leader's recovery loop each pass.",
	})
	if err != nil {
		return nil, fmt.Errorf("register recovery metrics: %w", err)
	}
	return &Metrics{LeaseExpired: expired.WithLabelValues(), Workers: workers.WithLabelValues()}, nil
}
