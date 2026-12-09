//go:build integration

package internalread

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/persistence"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/testutil"
)

func readOnlyEnv(t *testing.T) persistence.TxManager {
	t.Helper()
	db := testutil.NewFlowforgeDB(t)
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pg.NewTxManager(pool, clock.Real{}, nil)
}

func sqlState(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// A write injected into a read fails: every internal read runs in a READ ONLY transaction.
func TestReadOnly_AWriteFails(t *testing.T) {
	txm := readOnlyEnv(t)
	err := ReadOnly(t.Context(), txm, func(ctx context.Context, q persistence.Querier) error {
		_, err := q.Exec(ctx, `UPDATE cluster_state SET epoch = epoch + 1`)
		return err
	})
	if sqlState(err) != "25006" { // read_only_sql_transaction
		t.Fatalf("write in a read-only read: %v, want SQLSTATE 25006", err)
	}
}

// A slow statement is cancelled after StatementTimeout.
func TestReadOnly_StatementTimeout(t *testing.T) {
	txm := readOnlyEnv(t)
	start := time.Now() //nolint:forbidigo // measuring real elapsed time in a test
	err := ReadOnly(t.Context(), txm, func(ctx context.Context, q persistence.Querier) error {
		_, err := q.Exec(ctx, `SELECT pg_sleep(10)`)
		return err
	})
	elapsed := time.Since(start)                                              //nolint:forbidigo // measuring real elapsed time in a test
	if sqlState(err) != "57014" || elapsed > StatementTimeout+3*time.Second { // query_canceled
		t.Fatalf("slow statement: %v after %s, want SQLSTATE 57014 after about %s", err, elapsed, StatementTimeout)
	}
}
