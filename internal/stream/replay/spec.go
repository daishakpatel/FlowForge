// Package replay re-reads a bounded range of market.ticks through the processor's own stages
// (decode → persist → aggregate) to rebuild aggregates, isolated from live consumption (task
// 05.07, FR-KAFKA-13, ADR-012). A job is persisted in market_replay_jobs; its id is the
// idempotency key. Design and safety argument: docs/runbooks/market-data-replay.md.
package replay

import (
	"errors"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// Mode is how a replay's start is given (market_replay_jobs.mode).
type Mode string

// The replay modes.
const (
	ModeOffset    Mode = "offset"     // from FromOffset on each partition
	ModeTimestamp Mode = "timestamp"  // from the first record produced at or after FromTime
	ModeTimeRange Mode = "time_range" // ticks whose event time is in [FromTime, ToTime)
)

// Status is a job's lifecycle state (market_replay_jobs.status).
type Status string

// The job statuses: pending → running → succeeded | failed | cancelled; a pending job may also
// fail (retention guard) or be cancelled.
const (
	StatusPending   Status = "pending"
	StatusRunning   Status = "running"
	StatusSucceeded Status = "succeeded"
	StatusFailed    Status = "failed"
	StatusCancelled Status = "cancelled"
)

// Terminal reports whether s is final.
func (s Status) Terminal() bool {
	return s == StatusSucceeded || s == StatusFailed || s == StatusCancelled
}

// sources returns the statuses a job may move to `to` from (ADR-020: the store's conditional
// UPDATE takes them as its WHERE status = ANY(...)).
func sources(to Status) []Status {
	switch to {
	case StatusRunning:
		return []Status{StatusPending}
	case StatusSucceeded:
		return []Status{StatusRunning}
	case StatusFailed, StatusCancelled:
		return []Status{StatusPending, StatusRunning}
	}
	return nil
}

// IDPrefix prefixes the replay ids flowforgectl generates (ids.New(IDPrefix)).
const IDPrefix = "rpl"

// Spec is what to replay (task 05.07 ReplaySpec; stored as market_replay_jobs.spec). The range
// always ends at the topic's end offsets captured when the job starts, so a job terminates even
// while the topic grows.
type Spec struct {
	ID         string    `json:"id"` // the replay id: idempotency key; group flowforge-replay-<id>
	Mode       Mode      `json:"mode"`
	Partitions []int32   `json:"partitions,omitempty"`  // empty: all
	FromOffset *int64    `json:"from_offset,omitempty"` // ModeOffset only
	FromTime   time.Time `json:"from_time,omitzero"`    // ModeTimestamp (record time) and ModeTimeRange (event time)
	ToTime     time.Time `json:"to_time,omitzero"`      // ModeTimeRange only: exclusive
	Symbols    []string  `json:"symbols,omitempty"`     // empty: all
	DryRun     bool      `json:"dry_run,omitempty"`     // resolve and count the range; write nothing
}

// ErrInvalidSpec wraps every Validate error.
var ErrInvalidSpec = errors.New("invalid replay spec")

// idRE keeps the id usable in a Kafka group name and on a command line.
var idRE = regexp.MustCompile(`^[A-Za-z0-9._-]{1,100}$`)

// Validate checks s is complete and consistent for its mode.
func (s Spec) Validate() error {
	bad := func(format string, a ...any) error {
		return fmt.Errorf("%w: %s", ErrInvalidSpec, fmt.Sprintf(format, a...))
	}
	if !idRE.MatchString(s.ID) {
		return bad("id %q must be 1-100 letters, digits, '.', '_' or '-'", s.ID)
	}
	switch s.Mode {
	case ModeOffset:
		if s.FromOffset == nil || *s.FromOffset < 0 || !s.FromTime.IsZero() || !s.ToTime.IsZero() {
			return bad("mode offset takes from_offset >= 0 and no times")
		}
	case ModeTimestamp:
		if s.FromTime.IsZero() || s.FromOffset != nil || !s.ToTime.IsZero() {
			return bad("mode timestamp takes from_time only")
		}
	case ModeTimeRange:
		if s.FromTime.IsZero() || s.FromOffset != nil || !s.ToTime.After(s.FromTime) {
			return bad("mode time_range takes from_time before to_time")
		}
	default:
		return bad("unknown mode %q (offset, timestamp or time_range)", s.Mode)
	}
	for _, sym := range s.Symbols {
		if !domain.ValidSymbol(sym) {
			return bad("symbol %q is not a normalized symbol", sym)
		}
	}
	seen := map[int32]bool{}
	for _, p := range s.Partitions {
		if p < 0 || seen[p] {
			return bad("partition %d is negative or repeated", p)
		}
		seen[p] = true
	}
	return nil
}

// keep returns the pipeline's tick filter (processor.Config.Keep): the symbol set and, for
// ModeTimeRange, the event-time range. Nil when nothing is filtered.
func (s Spec) keep() func(domain.Tick) bool {
	ranged := s.Mode == ModeTimeRange
	if len(s.Symbols) == 0 && !ranged {
		return nil
	}
	syms := slices.Clone(s.Symbols)
	from, to := s.FromTime, s.ToTime
	return func(t domain.Tick) bool {
		if len(syms) > 0 && !slices.Contains(syms, t.Symbol) {
			return false
		}
		return !ranged || (!t.EventTime.Before(from) && t.EventTime.Before(to))
	}
}

// Group returns the replay's consumer group name. It keys the replay's own market_ingest_state
// rows (fresh watermarks), never the live group's; the replay commits no Kafka offsets.
func (s Spec) Group() string { return "flowforge-replay-" + s.ID }
