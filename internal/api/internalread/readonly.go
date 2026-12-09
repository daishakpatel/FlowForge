package internalread

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/daishakpatel/flowforge/internal/persistence"
)

// StatementTimeout bounds each statement of an internal read.
const StatementTimeout = 2 * time.Second

// ReadOnly runs fn in a READ ONLY transaction whose statements time out after
// StatementTimeout. Every /internal/v1 handler reads Postgres through it, so the AI plane
// cannot write even through a bug in a handler.
func ReadOnly(ctx context.Context, txm persistence.TxManager, fn func(ctx context.Context, q persistence.Querier) error) error {
	return txm.WithTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly}, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, fmt.Sprintf("SET LOCAL statement_timeout = %d", StatementTimeout.Milliseconds())); err != nil {
			return fmt.Errorf("set statement_timeout: %w", err)
		}
		return fn(ctx, tx)
	})
}
