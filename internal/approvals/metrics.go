package approvals

import (
	"context"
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

// Backlog is the approval requests awaiting an operator (08.03, ApprovalsPendingTooLong).
type Backlog struct {
	Pending   prometheus.Gauge // flowforge_approvals_pending
	OldestAge prometheus.Gauge // flowforge_approvals_oldest_pending_age_seconds
}

// NewBacklog registers the backlog gauges; ObserveBacklog sets them.
func NewBacklog(reg *obs.Registry) (*Backlog, error) {
	n, err := reg.Gauge(prometheus.GaugeOpts{Name: "flowforge_approvals_pending", Help: "Approval requests awaiting a decision (unexpired)."})
	if err != nil {
		return nil, fmt.Errorf("register approval metrics: %w", err)
	}
	age, err := reg.Gauge(prometheus.GaugeOpts{Name: "flowforge_approvals_oldest_pending_age_seconds",
		Help: "How long the oldest approval request awaiting a decision has waited; 0 when none."})
	if err != nil {
		return nil, fmt.Errorf("register approval metrics: %w", err)
	}
	return &Backlog{Pending: n.WithLabelValues(), OldestAge: age.WithLabelValues()}, nil
}

// ObserveBacklog sets b from the requests awaiting a decision now. On error b keeps its values.
func (s *Service) ObserveBacklog(ctx context.Context, b *Backlog) error {
	now := s.Clock.Now()
	n, age, err := s.Repo.PendingStats(ctx, s.DB, now)
	if err != nil {
		return err
	}
	b.Pending.Set(float64(n))
	b.OldestAge.Set(age.Seconds())
	return nil
}

// counted adds n to status's count; a Service without Decisions counts nothing.
func (s *Service) counted(status string, n int) {
	if s.Decisions != nil && n > 0 {
		s.Decisions.WithLabelValues(status).Add(float64(n))
	}
}
