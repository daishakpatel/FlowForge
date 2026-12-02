package replay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"

	"github.com/daishakpatel/flowforge/internal/persistence/mdsqlc"
)

// ErrNotFound means no job has the id.
var ErrNotFound = errors.New("replay job not found")

// PartitionProgress is one partition's range and how far it is durable: Next is the next offset
// to read, Start before any progress and End when the partition is done.
type PartitionProgress struct {
	Start int64 `json:"start"`
	End   int64 `json:"end"`
	Next  int64 `json:"next"`
}

// Progress is market_replay_jobs.progress.
type Progress struct {
	Partitions    map[int32]PartitionProgress `json:"partitions,omitempty"`
	Inserted      int64                       `json:"inserted"`       // ticks that were new (the rest of events_written were already stored)
	DLQSuppressed int64                       `json:"dlq_suppressed"` // invalid records in range (DLQ'd live); a replay does not send them. Undecodable ones count whatever the filter
}

// Job is a market_replay_jobs row. EventsRead counts the records in range handed to the
// pipeline (a dry run: the records in range); EventsWritten the ticks it stored or found stored.
type Job struct {
	ID            string     `json:"id"`
	Spec          Spec       `json:"spec"`
	Status        Status     `json:"status"`
	Progress      Progress   `json:"progress"`
	EventsRead    int64      `json:"events_read"`
	EventsWritten int64      `json:"events_written"`
	Error         string     `json:"error,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
	StartedAt     *time.Time `json:"started_at,omitempty"`
	FinishedAt    *time.Time `json:"finished_at,omitempty"`
}

// store is the job table (sqlc queries in internal/persistence/mdqueries/replay.sql).
type store struct{ q *mdsqlc.Queries }

// create inserts a pending job for s and reports whether it is new (false: the id exists).
func (st store) create(ctx context.Context, s Spec) (bool, error) {
	spec, err := json.Marshal(s)
	if err != nil {
		return false, fmt.Errorf("encode replay spec: %w", err)
	}
	n, err := st.q.CreateReplayJob(ctx, mdsqlc.CreateReplayJobParams{ID: s.ID, Mode: string(s.Mode), Spec: spec})
	if err != nil {
		return false, fmt.Errorf("create replay job %s: %w", s.ID, err)
	}
	return n == 1, nil
}

func (st store) get(ctx context.Context, id string) (Job, error) {
	r, err := st.q.GetReplayJob(ctx, id)
	if errors.Is(err, pgx.ErrNoRows) {
		return Job{}, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return Job{}, fmt.Errorf("read replay job %s: %w", id, err)
	}
	j := Job{ID: r.ID, Status: Status(r.Status), EventsRead: r.EventsRead, EventsWritten: r.EventsWritten,
		Error: r.Error.String, CreatedAt: r.CreatedAt.Time, StartedAt: timePtr(r.StartedAt), FinishedAt: timePtr(r.FinishedAt)}
	if err := json.Unmarshal(r.Spec, &j.Spec); err != nil {
		return Job{}, fmt.Errorf("decode replay job %s spec: %w", id, err)
	}
	if err := json.Unmarshal(r.Progress, &j.Progress); err != nil {
		return Job{}, fmt.Errorf("decode replay job %s progress: %w", id, err)
	}
	return j, nil
}

func timePtr(t pgtype.Timestamptz) *time.Time {
	if !t.Valid {
		return nil
	}
	return &t.Time
}

// counters is what a running job reports.
type counters struct {
	progress      Progress
	read, written int64
}

// transition moves job id to status `to` from an allowed status (sources) with c and, when not
// empty, an error message. It reports false when the job was not in an allowed status.
func (st store) transition(ctx context.Context, id string, to Status, c counters, msg string) (bool, error) {
	p, err := json.Marshal(c.progress)
	if err != nil {
		return false, fmt.Errorf("encode replay progress: %w", err)
	}
	from := sources(to)
	fs := make([]string, len(from))
	for i, s := range from {
		fs[i] = string(s)
	}
	n, err := st.q.TransitionReplayJob(ctx, mdsqlc.TransitionReplayJobParams{ID: id, Status: string(to), Progress: p,
		EventsRead: c.read, EventsWritten: c.written, Error: pgtype.Text{String: msg, Valid: msg != ""}, FromStatuses: fs})
	if err != nil {
		return false, fmt.Errorf("move replay job %s to %s: %w", id, to, err)
	}
	return n == 1, nil
}

// saveProgress records a running job's progress; false means it is no longer running.
func (st store) saveProgress(ctx context.Context, id string, c counters) (bool, error) {
	p, err := json.Marshal(c.progress)
	if err != nil {
		return false, fmt.Errorf("encode replay progress: %w", err)
	}
	n, err := st.q.UpdateReplayProgress(ctx, mdsqlc.UpdateReplayProgressParams{ID: id, Progress: p, EventsRead: c.read, EventsWritten: c.written})
	if err != nil {
		return false, fmt.Errorf("save replay job %s progress: %w", id, err)
	}
	return n == 1, nil
}

// cancel cancels a pending or running job; false when it was neither.
func (st store) cancel(ctx context.Context, id, reason string) (bool, error) {
	n, err := st.q.CancelReplayJob(ctx, mdsqlc.CancelReplayJobParams{ID: id, Reason: pgtype.Text{String: reason, Valid: true}})
	if err != nil {
		return false, fmt.Errorf("cancel replay job %s: %w", id, err)
	}
	return n == 1, nil
}
