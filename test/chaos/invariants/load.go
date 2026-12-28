package invariants

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Querier is the part of *pgxpool.Pool that Load uses.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Load reads the snapshot the checks judge from the flowforge database. It reads table by
// table, not in one transaction: call it once the system is quiet (after the heal), or expect
// a row written between two reads to be judged against a slightly older neighbour.
func Load(ctx context.Context, db Querier) (Snapshot, error) {
	var s Snapshot
	var err error
	if s.Runs, err = collect(ctx, db, `SELECT r.id, r.status, coalesce(d.definition->>'on_failure', '')
		FROM workflow_runs r JOIN workflow_definitions d ON d.id = r.definition_id`, func(r pgx.Rows) (Run, error) {
		var v Run
		return v, r.Scan(&v.ID, &v.Status, &v.OnFailure)
	}); err != nil {
		return s, err
	}
	if s.Tasks, err = collect(ctx, db, `SELECT id, run_id, task_key, task_type, status, run_if, depends_on,
		coalesce(supersedes_task_id, '') FROM workflow_tasks`, func(r pgx.Rows) (Task, error) {
		var v Task
		return v, r.Scan(&v.ID, &v.RunID, &v.Key, &v.Type, &v.Status, &v.RunIf, &v.DependsOn, &v.SupersedesID)
	}); err != nil {
		return s, err
	}
	if s.Attempts, err = collect(ctx, db, `SELECT id, task_id, status, fencing_token, started_at, finished_at
		FROM task_attempts`, func(r pgx.Rows) (Attempt, error) {
		var v Attempt
		return v, r.Scan(&v.ID, &v.TaskID, &v.Status, &v.Token, &v.StartedAt, &v.FinishedAt)
	}); err != nil {
		return s, err
	}
	if s.Events, err = collect(ctx, db, `SELECT event_id, event_type, coalesce(payload->>'approval_id', '')
		FROM workflow_events`, func(r pgx.Rows) (Event, error) {
		var v Event
		return v, r.Scan(&v.EventID, &v.Type, &v.ApprovalID)
	}); err != nil {
		return s, err
	}
	if s.Outbox, err = collect(ctx, db, `SELECT event_id, published_at IS NOT NULL FROM outbox`, func(r pgx.Rows) (Outbox, error) {
		var v Outbox
		return v, r.Scan(&v.EventID, &v.Published)
	}); err != nil {
		return s, err
	}
	s.Approvals, err = collect(ctx, db, `SELECT id, status FROM approval_requests`, func(r pgx.Rows) (Approval, error) {
		var v Approval
		return v, r.Scan(&v.ID, &v.Status)
	})
	return s, err
}

func collect[T any](ctx context.Context, db Querier, sql string, scan func(pgx.Rows) (T, error)) ([]T, error) {
	rows, err := db.Query(ctx, sql)
	if err != nil {
		return nil, fmt.Errorf("invariants: %w", err)
	}
	defer rows.Close()
	var out []T
	for rows.Next() {
		v, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("invariants: scan: %w", err)
		}
		out = append(out, v)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("invariants: %w", err)
	}
	return out, nil
}
