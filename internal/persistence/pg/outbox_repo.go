package pg

import (
	"context"
	"fmt"
	"math"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/sqlcgen"
)

// OutboxRepo implements persistence.OutboxRepo.
type OutboxRepo struct{}

var _ persistence.OutboxRepo = OutboxRepo{}

// LockUnpublished implements persistence.OutboxRepo.
func (OutboxRepo) LockUnpublished(ctx context.Context, tx pgx.Tx, limit int) ([]persistence.OutboxView, error) {
	rows, err := sqlcgen.New(tx).LockUnpublishedOutbox(ctx, int32(min(limit, math.MaxInt32))) //nolint:gosec // G115: clamped
	if err != nil {
		return nil, fmt.Errorf("lock unpublished outbox rows: %w", err)
	}
	return outboxViews(rows), nil
}

func outboxViews(rows []sqlcgen.Outbox) []persistence.OutboxView {
	out := make([]persistence.OutboxView, len(rows))
	for i, r := range rows {
		out[i] = persistence.OutboxView{ID: r.ID, EventID: r.EventID, Topic: r.Topic, Key: r.Key, Envelope: r.Envelope,
			CreatedAt: r.CreatedAt.Time, Attempts: int(r.Attempts), PermanentAttempts: int(r.PermanentAttempts)}
	}
	return out
}

// MarkPublished implements persistence.OutboxRepo.
func (OutboxRepo) MarkPublished(ctx context.Context, tx pgx.Tx, ids []int64, at time.Time) error {
	if err := sqlcgen.New(tx).MarkOutboxPublished(ctx, sqlcgen.MarkOutboxPublishedParams{PublishedAt: timestamptz(at), Ids: ids}); err != nil {
		return fmt.Errorf("mark %d outbox rows published: %w", len(ids), err)
	}
	return nil
}

// Backlog implements persistence.OutboxRepo.
func (OutboxRepo) Backlog(ctx context.Context, q persistence.Querier) (int64, *time.Time, error) {
	row, err := sqlcgen.New(q).OutboxBacklog(ctx)
	if err != nil {
		return 0, nil, fmt.Errorf("outbox backlog: %w", err)
	}
	return row.Backlog, timePtr(row.Oldest), nil
}

var _ persistence.OutboxFailureRepo = OutboxRepo{}

// LockUnpublishedExcept implements persistence.OutboxFailureRepo.
func (OutboxRepo) LockUnpublishedExcept(ctx context.Context, tx pgx.Tx, keys []string, limit int) ([]persistence.OutboxView, error) {
	rows, err := sqlcgen.New(tx).LockUnpublishedOutboxExcept(ctx, sqlcgen.LockUnpublishedOutboxExceptParams{
		Keys: keys, Lim: int32(min(limit, math.MaxInt32)), //nolint:gosec // G115: clamped
	})
	if err != nil {
		return nil, fmt.Errorf("lock unpublished outbox rows except %d keys: %w", len(keys), err)
	}
	return outboxViews(rows), nil
}

// RecordFailures implements persistence.OutboxFailureRepo.
func (OutboxRepo) RecordFailures(ctx context.Context, tx pgx.Tx, fs []persistence.OutboxFailure) error {
	if len(fs) == 0 {
		return nil
	}
	p := sqlcgen.RecordOutboxFailuresParams{Ids: make([]int64, len(fs)), Errors: make([]string, len(fs)), Permanents: make([]bool, len(fs))}
	for i, f := range fs {
		p.Ids[i], p.Errors[i], p.Permanents[i] = f.ID, f.Err, f.Permanent
	}
	if err := sqlcgen.New(tx).RecordOutboxFailures(ctx, p); err != nil {
		return fmt.Errorf("record %d outbox publish failures: %w", len(fs), err)
	}
	return nil
}

// MarkDead implements persistence.OutboxFailureRepo.
func (OutboxRepo) MarkDead(ctx context.Context, tx pgx.Tx, ids []int64, at time.Time) error {
	if len(ids) == 0 {
		return nil
	}
	if err := sqlcgen.New(tx).MarkOutboxDead(ctx, sqlcgen.MarkOutboxDeadParams{DeadAt: timestamptz(at), Ids: ids}); err != nil {
		return fmt.Errorf("mark %d outbox rows dead: %w", len(ids), err)
	}
	return nil
}
