//go:build integration

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

// childEnv makes this test binary run the processor instead of the tests (TestRun_KillNine).
const childEnv = "FF_PROCESSOR_TEST_CHILD"

func TestMain(m *testing.M) {
	if os.Getenv(childEnv) == "1" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		code := run(ctx, os.LookupEnv, os.Stderr, clock.Real{})
		stop()
		os.Exit(code)
	}
	tc.LeakCheck(m)
}

// TestRun_KillNineMidRunThenRestart is task 05.04 §8: a processor killed with SIGKILL mid-run
// loses nothing and stores nothing twice; after a restart, rows == unique events.
func TestRun_KillNineMidRunThenRestart(t *testing.T) {
	k := kafkatest.Start(t)
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	for _, topic := range []string{"market.ticks", "market.invalid"} { // the command's fixed 00E topics
		resp, err := adm.CreateTopic(t.Context(), 3, 1, nil, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			t.Fatal(err)
		}
	}
	db := tc.NewTimescale(t)
	if err := tc.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()

	const n = 20_000
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	base := clock.Real{}.Now().UTC().Add(-time.Hour)
	recs := make([]*kgo.Record, n)
	for i := range recs {
		sym := "SYM" + string(rune('A'+i%5))
		at := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
		recs[i] = &kgo.Record{Topic: "market.ticks", Key: []byte(sym), Value: fmt.Appendf(nil,
			`{"event_id":"e%d","event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":%q,`+
				`"payload":{"event_id":"e%d","symbol":%q,"event_time":%q,"price":10.5,"size":1,"source":"synthetic","sequence":%d}}`,
			i, at, sym, i, sym, at, i)}
	}
	if err := kp.Produce(t.Context(), recs...); err != nil {
		t.Fatal(err)
	}
	kp.Close(t.Context())

	env := append(os.Environ(), childEnv+"=1", "FF_KAFKA_BROKERS="+strings.Join(k.Brokers, ","), "FF_MD_PG_DSN="+db.DSN,
		"FF_PROCESSOR_HTTP_ADDR=127.0.0.1:0", "FF_STREAM_BATCH_SIZE=50", "FF_STREAM_PROVISIONAL_INTERVAL=200ms", "FF_LOG_LEVEL=warn")
	start := func() (*exec.Cmd, *bytes.Buffer) {
		cmd := exec.CommandContext(context.WithoutCancel(t.Context()), os.Args[0], "-test.run=^$") // #nosec G204 G702 -- this test binary, re-executed
		var out bytes.Buffer
		cmd.Env, cmd.Stdout, cmd.Stderr = env, &out, &out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		return cmd, &out
	}

	first, out1 := start()
	tc.WaitFor(t, func() bool { r := rows(t, pool); return r > n/10 }, 2*time.Minute)
	if err := first.Process.Kill(); err != nil { // SIGKILL: no shutdown, no final commit
		t.Fatal(err)
	}
	_ = first.Wait() // "signal: killed"
	killedAt := rows(t, pool)
	if killedAt >= n {
		t.Fatalf("the processor finished (%d rows) before it was killed; raise n", killedAt)
	}
	t.Logf("killed with %d of %d rows stored", killedAt, n)

	second, out2 := start()
	defer func() {
		if t.Failed() {
			t.Logf("first run:\n%s\nsecond run:\n%s", out1, out2)
		}
	}()
	tc.WaitFor(t, func() bool { return rows(t, pool) == n }, 2*time.Minute)
	// The aggregates recover too (05.05): the durable dirty set drains, and the 1m windows count
	// every stored tick exactly once.
	tc.WaitFor(t, func() bool {
		var dirty, counted int
		err := pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM market_dirty_windows),
			(SELECT coalesce(sum(event_count), 0) FROM market_aggregates WHERE window_size = '1m')`).Scan(&dirty, &counted)
		return err == nil && dirty == 0 && counted == n
	}, 2*time.Minute)
	if err := second.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := second.Wait(); err != nil {
		t.Errorf("restarted processor after SIGTERM: %v", err)
	}
	var total, unique, lo, hi int
	if err := pool.QueryRow(t.Context(), `SELECT count(*), count(DISTINCT event_id), min(sequence), max(sequence) FROM market_ticks`).
		Scan(&total, &unique, &lo, &hi); err != nil {
		t.Fatal(err)
	}
	if total != n || unique != n || lo != 0 || hi != n-1 { // sequences are 0..n-1: no gaps
		t.Errorf("rows %d, unique %d, sequences %d..%d; want %d, %d, 0..%d", total, unique, lo, hi, n, n, n-1)
	}
}

func rows(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM market_ticks`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
