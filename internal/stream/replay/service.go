package replay

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/pkg/events"
)

// Service errors.
var (
	// ErrIDConflict: the replay id is already used by a job with a different spec.
	ErrIDConflict = errors.New("replay id already used with a different spec")
	// ErrRunning: Run was asked for a job another runner is running.
	ErrRunning = errors.New("replay job is already running")
)

// Config is the replay's behaviour. Pipeline carries the processor's stream settings (batch,
// lateness, stages, commit interval, shutdown timeout); Group, Topic, InvalidTopic, Replay, Keep
// and BacklogMax are set per job. Aggregator is the live aggregator's configuration.
type Config struct {
	Topic           string // the ticks topic (market.ticks)
	InvalidTopic    string // where the live run's DLQ records go; a replay only counts them
	Pipeline        processor.Config
	Aggregator      aggregator.Config
	MaxEventsPerSec int           // FF_REPLAY_MAX_EVENTS_PER_SEC: the replay's read (and so write) rate
	StatusPoll      time.Duration // how often a running job checks it was cancelled (default 1s)
}

// Deps are the replay's collaborators; Publisher (market.aggregates) and Logger are optional.
type Deps struct {
	Pool      *pgxpool.Pool // the marketdata database
	Kafka     kafka.Config
	Publisher aggregator.Publisher
	Registry  *events.Registry
	Clock     clock.Clock
	Logger    *slog.Logger
}

// Service submits, runs, inspects and cancels replay jobs (task 05.07). It is the API of
// `flowforgectl replay`, the REPLAY_RANGE task handler (05.10) and the approved AI action
// replay_range (06.06). Jobs are idempotent by id: Submit of an existing id returns that job, and
// Run of a finished job returns it unchanged. Safe for concurrent use; a job runs in at most one
// Run at a time (the pending → running transition is conditional).
type Service struct {
	cfg   Config
	d     Deps
	store store
}

// New returns a Service.
func New(cfg Config, d Deps) *Service {
	if cfg.StatusPoll <= 0 {
		cfg.StatusPoll = time.Second
	}
	if d.Logger == nil {
		d.Logger = slog.New(slog.DiscardHandler)
	}
	return &Service{cfg: cfg, d: d, store: store{q: mdsqlc.New(d.Pool)}}
}

// Submit records a pending job for s, or returns the job already recorded under s.ID: unchanged
// when its spec is the same, with ErrIDConflict when it differs. It runs nothing (see Run).
func (s *Service) Submit(ctx context.Context, spec Spec) (Job, error) {
	if err := spec.Validate(); err != nil {
		return Job{}, err
	}
	spec.FromTime, spec.ToTime = utc(spec.FromTime), utc(spec.ToTime)
	if _, err := s.store.create(ctx, spec); err != nil {
		return Job{}, err
	}
	j, err := s.store.get(ctx, spec.ID)
	if err != nil {
		return Job{}, err
	}
	same, err := equalJSON(j.Spec, spec)
	if err != nil {
		return Job{}, err
	}
	if !same {
		return j, fmt.Errorf("%w: %s", ErrIDConflict, spec.ID)
	}
	return j, nil
}

func utc(t time.Time) time.Time {
	if t.IsZero() {
		return t
	}
	return t.UTC()
}

func equalJSON(a, b Spec) (bool, error) {
	ja, err := json.Marshal(a)
	if err != nil {
		return false, err
	}
	jb, err := json.Marshal(b)
	return bytes.Equal(ja, jb), err
}

// Get returns job id, or ErrNotFound.
func (s *Service) Get(ctx context.Context, id string) (Job, error) { return s.store.get(ctx, id) }

// Cancel cancels a pending or running job and returns it. A running job's runner stops within
// StatusPoll, drains what it has in flight and recomputes the windows it touched. A finished job
// is returned unchanged.
func (s *Service) Cancel(ctx context.Context, id string) (Job, error) {
	if _, err := s.store.cancel(ctx, id, "cancelled by request"); err != nil {
		return Job{}, err
	}
	return s.store.get(ctx, id)
}

// Run executes pending job id to its end and returns the job as it finished: succeeded,
// cancelled (by Cancel, or interrupted because ctx ended), or failed with the error. A job past
// the topic's retention fails at once with ErrExpired. A finished job is returned unchanged; a
// running one gives ErrRunning. An error reaching the broker before the job starts leaves it
// pending, to run again.
func (s *Service) Run(ctx context.Context, id string) (Job, error) {
	j, err := s.store.get(ctx, id)
	switch {
	case err != nil:
		return Job{}, err
	case j.Status.Terminal():
		return j, nil
	case j.Status == StatusRunning:
		return j, fmt.Errorf("%w: %s", ErrRunning, id)
	}
	ranges, err := s.resolve(ctx, j.Spec)
	if errors.Is(err, ErrExpired) || errors.Is(err, ErrInvalidSpec) {
		return s.fail(ctx, id, counters{}, err)
	}
	if err != nil {
		return j, err
	}
	c := counters{progress: Progress{Partitions: map[int32]PartitionProgress{}}}
	for p, r := range ranges {
		c.progress.Partitions[p] = PartitionProgress{Start: r.Start, End: r.End, Next: r.Start}
	}
	if ok, err := s.store.transition(ctx, id, StatusRunning, c, ""); err != nil || !ok {
		return s.after(ctx, id, err, ErrRunning) // cancelled or taken meanwhile
	}
	if j.Spec.DryRun || len(ranges) == 0 {
		for _, r := range ranges {
			c.read += r.End - r.Start // a dry run reports the records in range and reads none
		}
		if _, err := s.store.transition(ctx, id, StatusSucceeded, c, ""); err != nil {
			return Job{}, err
		}
		return s.store.get(ctx, id)
	}
	return s.finish(ctx, id, s.execute(ctx, j.Spec, ranges))
}

// resolve reads the topic's offsets and retention and resolves spec's ranges.
func (s *Service) resolve(ctx context.Context, spec Spec) (map[int32]Range, error) {
	adm, err := kafka.NewAdmin(s.d.Kafka)
	if err != nil {
		return nil, err
	}
	defer adm.Close()
	v, err := lookup(ctx, adm, s.cfg.Topic, spec)
	if err != nil {
		return nil, err
	}
	return resolve(spec, v, s.d.Clock.Now())
}

// finish records how an execution ended.
func (s *Service) finish(ctx context.Context, id string, o outcome) (Job, error) {
	end := context.WithoutCancel(ctx) // an interrupted job is still recorded
	switch {
	case o.done:
		if _, err := s.store.transition(end, id, StatusSucceeded, o.counters, ""); err != nil {
			return Job{}, err
		}
	case o.cancelled:
		// Cancel set the status; the counters stay as last saved (a cancelled job takes no update).
	case ctx.Err() != nil:
		if _, err := s.store.transition(end, id, StatusCancelled, o.counters, "interrupted: "+context.Cause(ctx).Error()); err != nil {
			return Job{}, err
		}
	default:
		return s.fail(end, id, o.counters, o.err)
	}
	return s.store.get(end, id)
}

// fail marks job id failed with err and returns it, with err.
func (s *Service) fail(ctx context.Context, id string, c counters, err error) (Job, error) {
	if err == nil {
		err = errors.New("replay stopped before reaching the end of its range")
	}
	if _, terr := s.store.transition(ctx, id, StatusFailed, c, err.Error()); terr != nil {
		return Job{}, errors.Join(err, terr)
	}
	j, gerr := s.store.get(ctx, id)
	return j, errors.Join(err, gerr)
}

// after returns the job as it is now, with err, or sentinel when the transition found the job
// in another status.
func (s *Service) after(ctx context.Context, id string, err, sentinel error) (Job, error) {
	j, gerr := s.store.get(ctx, id)
	if err == nil && gerr == nil && !j.Status.Terminal() {
		err = fmt.Errorf("%w: %s", sentinel, id)
	}
	return j, errors.Join(err, gerr)
}
