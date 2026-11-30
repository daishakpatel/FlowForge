//go:build integration

package processor_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/shopspring/decimal"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

// BenchmarkPersist compares the two batch writes task 05.04 §4 names, for a 500-tick batch of new
// rows: the shipped INSERT … SELECT unnest(…) ON CONFLICT DO NOTHING (one statement), and pgx
// CopyFrom into a temp table followed by INSERT … SELECT … ON CONFLICT DO NOTHING. Results:
// docs/architecture/stream-processor.md. Run: go test -tags integration -run '^$' -bench Persist
// ./internal/stream/processor/
func BenchmarkPersist(b *testing.B) {
	db := tc.NewTimescale(b)
	if err := tc.ApplyMigrations(b, db.DSN, "marketdata"); err != nil {
		b.Fatal(err)
	}
	pool, err := pg.NewPool(b.Context(), config.Secret(db.DSN))
	if err != nil {
		b.Fatal(err)
	}
	defer pool.Close()
	const size = 500
	base := clock.Real{}.Now().UTC().Add(-time.Hour)
	batchAt := func(i int) []processor.Row {
		rows := make([]processor.Row, size)
		for j := range rows {
			n := i*size + j
			rows[j] = processor.Row{Tick: domain.Tick{EventID: fmt.Sprintf("b%d", n), Symbol: "ACME", Price: decimal.RequireFromString("101.25"),
				Size: decimal.NewFromInt(10), EventTime: base.Add(time.Duration(n) * time.Microsecond), Source: "synthetic", Seq: int64(n)}, Offset: int64(n)}
		}
		return rows
	}

	b.Run("unnest", func(b *testing.B) {
		store := processor.NewPGStore(pool, "bench", "t", clock.Real{}.Now)
		for i := 0; b.Loop(); i++ {
			if n, err := store.Persist(b.Context(), batchAt(i), nil); err != nil || n != size {
				b.Fatalf("inserted %d, %v", n, err)
			}
		}
	})
	b.Run("copy_temp", func(b *testing.B) {
		for i := 0; b.Loop(); i++ {
			if n, err := copyTemp(b.Context(), pool, batchAt(1_000_000+i)); err != nil || n != size {
				b.Fatalf("inserted %d, %v", n, err)
			}
		}
	})
}

func copyTemp(ctx context.Context, pool *pgxpool.Pool, rows []processor.Row) (int64, error) {
	var n int64
	err := pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `CREATE TEMP TABLE IF NOT EXISTS ticks_in (LIKE market_ticks INCLUDING DEFAULTS) ON COMMIT DELETE ROWS`); err != nil {
			return err
		}
		now := clock.Real{}.Now()
		_, err := tx.CopyFrom(ctx, pgx.Identifier{"ticks_in"},
			[]string{"event_time", "symbol", "event_id", "price", "size", "source", "sequence", "ingested_at", "kafka_partition", "kafka_offset", "late"},
			pgx.CopyFromSlice(len(rows), func(i int) ([]any, error) {
				t := rows[i].Tick
				return []any{t.EventTime, t.Symbol, t.EventID, t.Price.String(), t.Size.String(), t.Source, t.Seq, now, rows[i].Partition, rows[i].Offset, rows[i].Late}, nil
			}))
		if err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `INSERT INTO market_ticks SELECT * FROM ticks_in ON CONFLICT (event_id, event_time) DO NOTHING`)
		n = tag.RowsAffected()
		return err
	})
	return n, err
}
