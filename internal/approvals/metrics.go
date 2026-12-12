package approvals

import (
	"fmt"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/daishakpatel/flowforge/internal/obs"
)

// NewDecisions registers flowforge_approvals_total{status} (08.02): approval requests that
// reached status (APPROVED, REJECTED, EXPIRED, EXECUTED, FAILED), counted once each after the
// transaction that moved them commits.
func NewDecisions(reg *obs.Registry) (*prometheus.CounterVec, error) {
	c, err := reg.Counter(prometheus.CounterOpts{
		Name: "flowforge_approvals_total", Help: "Approval requests decided, expired or executed, by the status they reached.",
	}, "status")
	if err != nil {
		return nil, fmt.Errorf("register approval metrics: %w", err)
	}
	return c, nil
}

// counted adds n to status's count; a Service without Decisions counts nothing.
func (s *Service) counted(status string, n int) {
	if s.Decisions != nil && n > 0 {
		s.Decisions.WithLabelValues(status).Add(float64(n))
	}
}
