//go:build fault

package streaming_test

// The streaming fault suite's harness (task 05.10): every scenario feeds the canonical
// market-data batch (marketdata.CanonicalSpec) to a processor under one fault, then checks that
// nothing was lost or stored twice, that the stored windows converge to the committed golden
// digest (testdata/golden/market-data-hourly.sha256), and that the stage queues and the heap
// stay bounded. Each run appends one row to FF_FAULT_RESULTS (rendered by scripts/chaos into
// docs/testing/streaming-fault-report.md).

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/persistence/pg"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
	"github.com/daishakpatel/flowforge/pkg/events"
)

const (
	queueDepth     = 4                // per stage queue; 4 queues, so at most 16 batches queued (05.06)
	maxQueued      = 4 * queueDepth   // the bound the sampler checks
	heapBound      = 64 << 20         // heap growth bound while a scenario runs (05.06's slow-DB test)
	convergeWithin = 2 * time.Minute  // the convergence target each scenario reports against
	faultFor       = 8 * time.Second  // how long a cut lasts
	settle         = 20 * time.Second // the scenario's own waits for progress
)

// processorBin is flowforge-processor, built by TestMain for the kill -9 scenario.
var processorBin string

func TestMain(m *testing.M) {
	dir, err := os.MkdirTemp("", "flowforge-fault-bin-")
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	_, file, _, _ := runtime.Caller(0)
	root := filepath.Join(filepath.Dir(file), "..", "..", "..")
	processorBin = filepath.Join(dir, "flowforge-processor")
	cmd := exec.CommandContext(context.Background(), "go", "build", "-o", processorBin, "./cmd/flowforge-processor") //nolint:gosec // a fixed package
	cmd.Dir, cmd.Stdout, cmd.Stderr = root, os.Stderr, os.Stderr
	if err := cmd.Run(); err != nil {
		fmt.Fprintln(os.Stderr, "build flowforge-processor:", err)
		os.Exit(1)
	}
	code := m.Run()
	_ = os.RemoveAll(dir) // best effort
	os.Exit(code)
}

func repoFile(rel string) string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", "..", rel)
}

// result is one scenario run: the row format of 04.08's suite (scripts/chaos).
type result struct {
	ID         string   `json:"id"`
	Scenario   string   `json:"scenario"`
	Level      string   `json:"level"` // in-process | process
	Fault      string   `json:"fault"`
	Expected   string   `json:"expected"`
	Observed   string   `json:"observed"`
	Pass       bool     `json:"pass"`
	TTRSeconds *float64 `json:"ttr_seconds,omitempty"` // from the fault's end to convergence
	Target     string   `json:"target,omitempty"`
	TargetMet  *bool    `json:"target_met,omitempty"`
	Ops        int      `json:"ops"` // ticks checked
	At         string   `json:"at"`
}

// scenario is one run of one scenario.
type scenario struct {
	t        *testing.T
	row      result
	observed []string
	checked  bool
}

func newScenario(t *testing.T, id, level, name, fault, expected string) *scenario {
	t.Helper()
	s := &scenario{t: t, row: result{ID: id, Scenario: name, Level: level, Fault: fault, Expected: expected,
		Target: fmt.Sprintf("converges ≤ %s", convergeWithin)}}
	t.Cleanup(s.finish)
	return s
}

func (s *scenario) observe(format string, a ...any) {
	s.t.Helper()
	msg := fmt.Sprintf(format, a...)
	s.observed = append(s.observed, msg)
	s.t.Log(msg)
}

// finish appends the row to FF_FAULT_RESULTS (when set). A scenario that did not reach its checks
// failed.
func (s *scenario) finish() {
	s.row.Pass = !s.t.Failed() && s.checked
	met := s.row.TTRSeconds != nil && *s.row.TTRSeconds <= convergeWithin.Seconds()
	s.row.TargetMet = &met
	s.row.Observed = strings.Join(s.observed, "; ")
	if s.t.Failed() {
		s.row.Observed += " (FAILED; see the test log)"
	}
	s.row.At = clock.Real{}.Now().UTC().Format(time.RFC3339)
	path := os.Getenv("FF_FAULT_RESULTS")
	if path == "" {
		return
	}
	line, err := json.Marshal(s.row)
	if err != nil {
		s.t.Errorf("encode result: %v", err)
		return
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600) //nolint:gosec // G304: the operator's results file
	if err != nil {
		s.t.Errorf("open results: %v", err)
		return
	}
	defer func() { _ = f.Close() }()
	if _, err := f.Write(append(line, '\n')); err != nil {
		s.t.Errorf("write result: %v", err)
	}
}

// flakyNet is a Kafka dialer that can take the broker away: while down, it refuses new
// connections and has dropped the open ones, as a broker restart does to its clients.
type flakyNet struct {
	mu    sync.Mutex
	down  bool
	conns map[net.Conn]struct{}
}

func (f *flakyNet) dial(ctx context.Context, network, host string) (net.Conn, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down {
		return nil, errors.New("fault: broker unreachable")
	}
	c, err := (&net.Dialer{}).DialContext(ctx, network, host)
	if err == nil {
		f.conns[c] = struct{}{}
	}
	return c, err
}

func (f *flakyNet) setDown(down bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.down = down
	if down {
		for c := range f.conns {
			_ = c.Close()
		}
		clear(f.conns)
	}
}

// env is one scenario's world: a topic of its own on the shared broker, its own TimescaleDB
// behind a proxy (database faults), and the canonical batch.
type env struct {
	t        *testing.T
	k        *kafkatest.Broker
	topic    string
	invalid  string
	dsn      string // direct
	proxy    *tc.Proxy
	proxyDSN string // what the pipelines use
	pool     *pgxpool.Pool
	net      *flakyNet
	kp       *kafka.Producer // the test's own, never cut
	reg      *events.Registry
	spec     marketdata.GenerateSpec
	ticks    []domain.Tick
	golden   string
}

func newEnv(t *testing.T, partitions int32) *env {
	t.Helper()
	k := kafkatest.Start(t)
	db := tc.NewTimescale(t)
	if err := tc.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	pool, err := pg.NewPool(t.Context(), config.Secret(db.DSN))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	proxy, proxyDSN := tc.ProxyDSN(t, db.DSN)
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { kp.Close(context.Background()) })
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	spec := marketdata.CanonicalSpec(clock.Real{}.Now())
	ticks, err := spec.Ticks(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(repoFile("testdata/golden/market-data-hourly.sha256"))
	if err != nil {
		t.Fatal(err)
	}
	e := &env{t: t, k: k, topic: k.Topic(t, partitions), invalid: k.Topic(t, 1), dsn: db.DSN, proxy: proxy, proxyDSN: proxyDSN,
		pool: pool, net: &flakyNet{conns: map[net.Conn]struct{}{}}, kp: kp, reg: reg, spec: spec, ticks: ticks,
		golden: strings.TrimSpace(string(raw))}
	if got := e.expectedDigest(); got != e.golden {
		t.Fatalf("the canonical batch's digest %s is not the golden %s", got, e.golden)
	}
	return e
}

func (e *env) expectedDigest() string {
	rows, err := digest.FromTicks(e.ticks, e.spec.Start)
	if err != nil {
		e.t.Fatal(err)
	}
	return digest.Sum(rows)
}

// publish sends ticks to topic (default the env's) through the producer, 500 at a time.
func (e *env) publish(ticks []domain.Tick, topic ...string) {
	e.t.Helper()
	m, err := producer.NewMetrics(obs.NewRegistry())
	if err != nil {
		e.t.Fatal(err)
	}
	opts := producer.Options{TicksTopic: e.topic, InvalidTopic: e.invalid}
	if len(topic) > 0 {
		opts.TicksTopic = topic[0]
	}
	p := producer.New(e.kp, e.reg, clock.Real{}, m, opts)
	for i := 0; i < len(ticks); i += 500 {
		if _, err := p.Publish(e.t.Context(), ticks[i:min(i+500, len(ticks))]); err != nil {
			e.t.Fatal(err)
		}
	}
}

// pipeline is an in-process processor (stream pipeline, consumer and aggregator), wired as
// cmd/flowforge-processor wires them, on the proxied database and the cuttable dialer.
type pipeline struct {
	m    *processor.Metrics
	stop func() error
}

func (e *env) start(group string) *pipeline {
	e.t.Helper()
	pool, err := pg.NewPool(e.t.Context(), config.Secret(e.proxyDSN))
	if err != nil {
		e.t.Fatal(err)
	}
	dlq, err := kafka.NewProducer(e.k.Config(), kgo.Dialer(e.net.dial))
	if err != nil {
		e.t.Fatal(err)
	}
	m, err := processor.NewMetrics(obs.NewRegistry())
	if err != nil {
		e.t.Fatal(err)
	}
	am, err := aggregator.NewMetrics(obs.NewRegistry())
	if err != nil {
		e.t.Fatal(err)
	}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	clk := clock.Real{}
	agg := aggregator.New(aggregator.Config{ProvisionalInterval: 200 * time.Millisecond, AllowedLateness: domain.DefaultAllowedLateness, MaxDirty: 100_000},
		aggregator.Deps{Store: aggregator.NewPGStore(pool), Registry: e.reg, Clock: clk, Metrics: am, Logger: logger})
	p := processor.New(processor.Config{Group: group, Topic: e.topic, InvalidTopic: e.invalid, BatchSize: 500,
		BatchMaxWait: 100 * time.Millisecond, AllowedLateness: domain.DefaultAllowedLateness, MaxLateness: 10 * time.Minute,
		QueueDepth: queueDepth, DecodeWorkers: 2, PersistWorkers: 2, CommitInterval: 200 * time.Millisecond,
		ShutdownTimeout: 10 * time.Second, BacklogMax: 100_000},
		processor.Deps{DLQ: dlq, Store: processor.NewPGStore(pool, group, e.topic, clk.Now), Sink: agg, Backlog: agg.Backlog,
			Registry: e.reg, Clock: clk, Metrics: m, Logger: logger})
	cons, err := kafka.NewStreamConsumer(e.k.Config(), group, e.topic, p, kafka.StreamOptions{SessionTimeout: 6 * time.Second,
		ClientOpts: []kgo.Opt{kgo.Dialer(e.net.dial)}})
	if err != nil {
		e.t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	var wg sync.WaitGroup
	wg.Go(func() { _ = agg.Run(ctx) })
	go func() { done <- p.Run(ctx, cons) }()
	var once sync.Once
	var runErr error
	pl := &pipeline{m: m}
	pl.stop = func() error {
		once.Do(func() {
			cancel()
			runErr = <-done
			cons.Close()
			wg.Wait()
			dlq.Close(context.Background())
			pool.Close()
		})
		return runErr
	}
	e.t.Cleanup(func() { _ = pl.stop() })
	return pl
}

// counts returns the batch's stored ticks and distinct event ids.
func (e *env) counts(ctx context.Context) (rows, unique int) {
	e.t.Helper()
	err := e.pool.QueryRow(ctx, `SELECT count(*), count(DISTINCT event_id) FROM market_ticks
		WHERE symbol = ANY($1) AND event_time >= $2 AND event_time < $3`,
		e.spec.Symbols, e.spec.Start, e.spec.Start.Add(5*time.Minute)).Scan(&rows, &unique)
	if err != nil {
		e.t.Fatal(err)
	}
	return rows, unique
}

// converged reports whether every tick is stored once, the aggregator is idle and the stored
// windows' digest is the golden one.
func (e *env) converged(ctx context.Context) bool {
	rows, unique := e.counts(ctx)
	if rows != len(e.ticks) || unique != len(e.ticks) {
		return false
	}
	var dirty int
	if err := e.pool.QueryRow(ctx, `SELECT count(*) FROM market_dirty_windows`).Scan(&dirty); err != nil || dirty > 0 {
		return false
	}
	ws, err := digest.Read(ctx, e.pool, e.spec.Symbols, e.spec.Start, e.spec.Start.Add(5*time.Minute), e.spec.Start)
	return err == nil && digest.Sum(ws) == e.golden
}

// converge waits for convergence, measuring from since (the fault's end), and checks no tick was
// lost or stored twice. It records the time to converge in the row.
func (s *scenario) converge(e *env, since time.Time) {
	s.t.Helper()
	ok := tc.Eventually(func() bool { return e.converged(s.t.Context()) }, 2*convergeWithin, 200*time.Millisecond)
	rows, unique := e.counts(s.t.Context())
	if !ok {
		ws, _ := digest.Read(s.t.Context(), e.pool, e.spec.Symbols, e.spec.Start, e.spec.Start.Add(5*time.Minute), e.spec.Start)
		s.t.Fatalf("not converged within %s: %d rows, %d distinct of %d ticks; digest %s, golden %s",
			2*convergeWithin, rows, unique, len(e.ticks), digest.Sum(ws), e.golden)
	}
	ttr := clock.Real{}.Now().Sub(since).Seconds()
	s.row.TTRSeconds, s.row.Ops, s.checked = &ttr, len(e.ticks), true
	s.observe("converged %.1f s after the fault: %d ticks stored once each, digest = golden", ttr, rows)
}

// bounds samples the stage queues and the heap until the returned func is called, which checks
// them: at most maxQueued batches queued, heap growth at most heapBound.
func (s *scenario) bounds(m *processor.Metrics) func() {
	s.t.Helper()
	runtime.GC()
	var base runtime.MemStats
	runtime.ReadMemStats(&base)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	var peakQueued float64
	var peakHeap uint64
	wg.Go(func() {
		for ctx.Err() == nil {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			peakHeap = max(peakHeap, ms.HeapAlloc)
			peakQueued = max(peakQueued, promtest.ToFloat64(m.Queued))
			_ = clock.Real{}.Sleep(ctx, 100*time.Millisecond) // sampling over time, not synchronizing
		}
	})
	return func() {
		cancel()
		wg.Wait()
		grew := int64(peakHeap) - int64(base.HeapAlloc) // #nosec G115 -- heap sizes are far below 2^63
		s.observe("peak %v queued batches (bound %d), heap grew %d MiB (bound %d MiB)", peakQueued, maxQueued, grew>>20, heapBound>>20)
		if peakQueued > maxQueued || grew > heapBound {
			s.t.Errorf("bounds broken: %v queued batches (max %d), heap +%d bytes (max %d)", peakQueued, maxQueued, grew, heapBound)
		}
	}
}

// waitRows waits until at least n of the batch's ticks are stored.
func (e *env) waitRows(n int) {
	e.t.Helper()
	tc.WaitFor(e.t, func() bool { rows, _ := e.counts(e.t.Context()); return rows >= n }, settle*3)
}
