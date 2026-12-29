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
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

// childEnv makes this test binary run the processor instead of the tests.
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

// rig is one test's processor setup: the command's fixed topics on this binary's broker, the
// test's own database, n ticks published, and the test's group starting after any earlier
// test's records.
type rig struct {
	t     *testing.T
	k     *kafkatest.Broker
	adm   *kadm.Client
	pool  *pgxpool.Pool
	group string
	base  map[int32]int64 // the topic's end offsets before this test published
	env   []string
	n     int
}

func newRig(t *testing.T, group string, n int, extraEnv ...string) *rig {
	t.Helper()
	k := kafkatest.Start(t)
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adm.Close)
	// The command's fixed 00E topics. Without market.aggregates every aggregation cycle waited out
	// its 10 s publish timeout, which made the kill test miss its deadline on CI (10.01).
	for _, topic := range []string{"market.ticks", "market.invalid", "market.aggregates"} {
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
	t.Cleanup(pool.Close)
	r := &rig{t: t, k: k, adm: adm, pool: pool, group: group, n: n}
	r.base = r.ends()
	commits := kadm.Offsets{}
	for p, o := range r.base {
		commits.Add(kadm.Offset{Topic: "market.ticks", Partition: p, At: o, LeaderEpoch: -1})
	}
	if err := adm.CommitAllOffsets(t.Context(), group, commits); err != nil {
		t.Fatal(err)
	}
	r.publish()
	r.env = append(os.Environ(), childEnv+"=1", "FF_KAFKA_BROKERS="+strings.Join(k.Brokers, ","), "FF_MD_PG_DSN="+db.DSN,
		"FF_STREAM_GROUP="+group, "FF_PROCESSOR_HTTP_ADDR=127.0.0.1:0", "FF_STREAM_BATCH_SIZE=50",
		"FF_STREAM_PROVISIONAL_INTERVAL=200ms", "FF_LOG_LEVEL=warn")
	r.env = append(r.env, extraEnv...)
	return r
}

func (r *rig) ends() map[int32]int64 {
	r.t.Helper()
	ends, err := r.adm.ListEndOffsets(r.t.Context(), "market.ticks")
	if err != nil {
		r.t.Fatal(err)
	}
	out := map[int32]int64{}
	ends.Each(func(o kadm.ListedOffset) { out[o.Partition] = o.Offset })
	return out
}

// publish writes n valid ticks with sequences 0..n-1 (gaps would show), over five symbols.
func (r *rig) publish() {
	r.t.Helper()
	kp, err := kafka.NewProducer(r.k.Config())
	if err != nil {
		r.t.Fatal(err)
	}
	defer kp.Close(context.Background())
	base := clock.Real{}.Now().UTC().Add(-time.Hour)
	for start := 0; start < r.n; start += 10_000 {
		var recs []*kgo.Record
		for i := start; i < min(r.n, start+10_000); i++ {
			sym := "SYM" + string(rune('A'+i%5))
			at := base.Add(time.Duration(i) * time.Millisecond).Format(time.RFC3339Nano)
			id := fmt.Sprintf("%s-%d", r.group, i)
			recs = append(recs, &kgo.Record{Topic: "market.ticks", Key: []byte(sym), Value: fmt.Appendf(nil,
				`{"event_id":%q,"event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":%q,`+
					`"payload":{"event_id":%q,"symbol":%q,"event_time":%q,"price":10.5,"size":1,"source":"synthetic","sequence":%d}}`,
				id, at, sym, id, sym, at, i)})
		}
		if err := kp.Produce(r.t.Context(), recs...); err != nil {
			r.t.Fatal(err)
		}
	}
}

// syncBuffer is the child's output: a failing test prints it while the child still writes (10.01).
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}
func (s *syncBuffer) String() string { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// start runs the processor as a child process (this test binary, re-executed).
func (r *rig) start() (*exec.Cmd, *syncBuffer) {
	r.t.Helper()
	cmd := exec.CommandContext(context.WithoutCancel(r.t.Context()), os.Args[0], "-test.run=^$") // #nosec G204 G702 -- this test binary, re-executed
	var out syncBuffer
	cmd.Env, cmd.Stdout, cmd.Stderr = r.env, &out, &out
	if err := cmd.Start(); err != nil {
		r.t.Fatal(err)
	}
	return cmd, &out
}

func (r *rig) rows() int {
	r.t.Helper()
	var n int
	if err := r.pool.QueryRow(context.Background(), `SELECT count(*) FROM market_ticks`).Scan(&n); err != nil {
		r.t.Fatal(err)
	}
	return n
}

// complete checks that every tick is stored exactly once, without gaps, and counted once by the
// aggregates (05.05).
func (r *rig) complete() {
	r.t.Helper()
	tc.WaitFor(r.t, func() bool { return r.rows() == r.n }, 3*time.Minute)
	tc.WaitFor(r.t, func() bool {
		var dirty, counted int
		err := r.pool.QueryRow(context.Background(), `SELECT (SELECT count(*) FROM market_dirty_windows),
			(SELECT coalesce(sum(event_count), 0) FROM market_aggregates WHERE window_size = '1m')`).Scan(&dirty, &counted)
		return err == nil && dirty == 0 && counted == r.n
	}, 3*time.Minute)
	var total, unique, lo, hi int
	if err := r.pool.QueryRow(r.t.Context(), `SELECT count(*), count(DISTINCT event_id), min(sequence), max(sequence) FROM market_ticks`).
		Scan(&total, &unique, &lo, &hi); err != nil {
		r.t.Fatal(err)
	}
	if total != r.n || unique != r.n || lo != 0 || hi != r.n-1 {
		r.t.Errorf("rows %d, unique %d, sequences %d..%d; want %d, %d, 0..%d", total, unique, lo, hi, r.n, r.n, r.n-1)
	}
}

// TestRun_KillNineTwentyTimesThenRestart is task 05.06 §8's crash test: the processor is killed
// with SIGKILL mid-run 20 times; after a last restart no tick is lost and none is stored twice.
// A 6 s session timeout lets the group drop each dead member quickly.
func TestRun_KillNineTwentyTimesThenRestart(t *testing.T) {
	r := newRig(t, "kill", 100_000, "FF_STREAM_SESSION_TIMEOUT=6s")
	var logs []*syncBuffer
	defer func() {
		if t.Failed() && len(logs) > 0 {
			t.Logf("last run:\n%s", logs[len(logs)-1])
		}
	}()
	for kill := 1; kill <= 20; kill++ {
		before := r.rows()
		cmd, out := r.start()
		logs = append(logs, out)
		tc.WaitFor(t, func() bool { return r.rows() >= before+200 || r.rows() == r.n }, 2*time.Minute)
		if err := cmd.Process.Kill(); err != nil { // SIGKILL: no drain, no final commit
			t.Fatal(err)
		}
		_ = cmd.Wait() // "signal: killed"
		if got := r.rows(); got == r.n {
			t.Fatalf("all %d ticks stored after %d kills; raise n so every kill lands mid-run", r.n, kill)
		}
	}
	t.Logf("20 kills, %d of %d ticks stored", r.rows(), r.n)
	last, out := r.start()
	logs = append(logs, out)
	r.complete()
	if err := last.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	if err := last.Wait(); err != nil {
		t.Errorf("last processor after SIGTERM: %v", err)
	}
}

// TestRun_SIGTERMUnderLoadDrainsAndCommits is task 05.06 §8's graceful shutdown: SIGTERM mid-load
// makes the processor exit 0 within FF_SHUTDOWN_TIMEOUT, with the group's committed offsets equal
// to what it stored (every offset it processed is committed; nothing unstored is).
func TestRun_SIGTERMUnderLoadDrainsAndCommits(t *testing.T) {
	r := newRig(t, "term", 50_000, "FF_SHUTDOWN_TIMEOUT=20s")
	cmd, out := r.start()
	defer func() {
		if t.Failed() {
			t.Logf("processor output:\n%s", out)
		}
	}()
	tc.WaitFor(t, func() bool { return r.rows() > r.n/5 }, 2*time.Minute)
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		t.Fatal(err)
	}
	exited := make(chan error, 1)
	go func() { exited <- cmd.Wait() }()
	select {
	case err := <-exited:
		if err != nil {
			t.Fatalf("exit after SIGTERM: %v (want code 0)", err)
		}
	case <-time.After(30 * time.Second): //nolint:forbidigo // the shutdown's deadline, with slack
		_ = cmd.Process.Kill()
		t.Fatal("no exit within FF_SHUTDOWN_TIMEOUT (20 s) and 10 s of slack")
	}
	stored := r.rows()
	if stored >= r.n {
		t.Fatalf("all %d ticks stored before the SIGTERM; raise n", r.n)
	}
	committed, err := r.adm.FetchOffsets(t.Context(), r.group)
	if err != nil {
		t.Fatal(err)
	}
	processed := map[int32]int64{}
	rows, err := r.pool.Query(t.Context(), `SELECT kafka_partition, max(kafka_offset) + 1 FROM market_ticks GROUP BY 1 LIMIT 100`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var p int32
		var next int64
		if err := rows.Scan(&p, &next); err != nil {
			t.Fatal(err)
		}
		processed[p] = next
	}
	rows.Close()
	for p, base := range r.base {
		want := base
		if next, ok := processed[p]; ok {
			want = next
		}
		got, _ := committed.Lookup("market.ticks", p)
		if got.At != want {
			t.Errorf("partition %d: committed %d, processed through %d", p, got.At, want)
		}
	}
	t.Logf("SIGTERM after %d of %d ticks: exit 0, commits match", stored, r.n)
}
