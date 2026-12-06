//go:build fault

package streaming_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	promtest "github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/processor"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/stream/replay"
	tc "github.com/daishakpatel/flowforge/internal/testutil"
)

func now() time.Time { return clock.Real{}.Now() }

// chunks splits ticks into n nearly equal parts, in order.
func chunks(ticks []domain.Tick, n int) [][]domain.Tick {
	var out [][]domain.Tick
	for i := range n {
		out = append(out, ticks[i*len(ticks)/n:(i+1)*len(ticks)/n])
	}
	return out
}

// TestFault_01_ProcessorKillNine: the real flowforge-processor, killed with SIGKILL (no drain, no
// final commit) five times while it ingests, then started once more.
func TestFault_01_ProcessorKillNine(t *testing.T) {
	s := newScenario(t, "1", "process", "Processor kill -9",
		"SIGKILL to flowforge-processor 5 times mid-ingest (no drain, no final commit), then a restart",
		"uncommitted offsets are redelivered and deduplicated, the durable dirty set is recomputed: no loss, no double count, golden digest, queues bounded")
	e := newEnv(t, 3)
	ensureTopics(t, e.k, producer.TopicTicks, producer.TopicInvalid, aggregator.TopicAggregates)
	group := kafkatest.Name("kill")
	parts := chunks(e.ticks, 6)
	killed := 0
	for i := range 5 {
		before, _ := e.counts(t.Context())
		e.publish(parts[i], producer.TopicTicks)
		p := startProcess(t, e, group)
		e.waitRows(before + 1)
		if p.kill() {
			killed++
		}
	}
	rows, _ := e.counts(t.Context())
	s.observe("%d kills; %d of %d ticks stored before the last start", killed, rows, len(e.ticks))
	e.publish(parts[5], producer.TopicTicks)
	since := now()
	p := startProcess(t, e, group)
	s.converge(e, since)
	s.observe("peak %d queued batches in the last run (bound %d)", p.peakQueued(), maxQueued)
	if p.peakQueued() > maxQueued {
		t.Errorf("%d batches queued; the bound is %d", p.peakQueued(), maxQueued)
	}
	if err := p.term(); err != nil {
		t.Errorf("the last processor after SIGTERM: %v", err)
	}
}

// TestFault_02_BrokerRestart: every Kafka connection of the processor (consumer and DLQ producer)
// is dropped and refused for faultFor mid-ingest, as a broker restart does.
func TestFault_02_BrokerRestart(t *testing.T) {
	s := newScenario(t, "2", "in-process", "Kafka broker restart",
		fmt.Sprintf("the processor's broker connections dropped and refused for %s mid-ingest", faultFor),
		"the consumer reconnects and resumes from its committed offsets: no loss, no double count, golden digest")
	e := newEnv(t, 3)
	p := e.start(kafkatest.Name("broker"))
	check := s.bounds(p.m)
	half := len(e.ticks) / 2
	e.publish(e.ticks[:half])
	e.waitRows(1)
	e.net.setDown(true)
	e.publish(e.ticks[half:])                     // the producer side is another client: it keeps writing
	_ = clock.Real{}.Sleep(t.Context(), faultFor) // the outage lasts faultFor
	rows, _ := e.counts(t.Context())
	s.observe("%d of %d ticks stored when the broker came back", rows, len(e.ticks))
	e.net.setDown(false)
	s.converge(e, now())
	check()
}

// TestFault_03_TimescaleOutage: the database is cut (connections dropped, new ones refused) for
// faultFor mid-ingest.
func TestFault_03_TimescaleOutage(t *testing.T) {
	s := newScenario(t, "3", "in-process", "TimescaleDB outage",
		fmt.Sprintf("the processor's database connections cut for %s mid-ingest", faultFor),
		"failed batch writes are retried and no offset is committed past a failed write: no loss, golden digest, queues bounded (backpressure itself: scenario 9)")
	e := newEnv(t, 3)
	p := e.start(kafkatest.Name("db-out"))
	check := s.bounds(p.m)
	e.publish(e.ticks)
	e.waitRows(1)
	e.proxy.Cut()
	pausedDuring := tc.Eventually(func() bool { return promtest.ToFloat64(p.m.Backpressure) == 1 }, faultFor, 50*time.Millisecond)
	_ = clock.Real{}.Sleep(t.Context(), faultFor/2) // the rest of the outage
	e.proxy.Restore()
	s.observe("backpressure engaged during the outage: %v; %v failed batch writes", pausedDuring,
		promtest.ToFloat64(p.m.BatchFailures.WithLabelValues("db")))
	s.converge(e, now())
	check()
}

// TestFault_04_DuplicateStorm: the whole batch is delivered three times (identical records,
// identical event ids), as producer retries and replays do.
func TestFault_04_DuplicateStorm(t *testing.T) {
	s := newScenario(t, "4", "in-process", "Duplicate storm",
		"the batch published 3 times (every tick delivered 3 times, same event ids)",
		"every duplicate is recognised by event id and counted, never stored or aggregated twice: golden digest")
	e := newEnv(t, 3)
	p := e.start(kafkatest.Name("dups"))
	check := s.bounds(p.m)
	for range 3 {
		e.publish(e.ticks)
	}
	s.converge(e, now())
	tc.WaitFor(t, func() bool { return promtest.ToFloat64(p.m.Duplicates) >= float64(2*len(e.ticks)) }, settle)
	s.observe("%v duplicates counted (2 × %d expected)", promtest.ToFloat64(p.m.Duplicates), len(e.ticks))
	check()
}

// TestFault_05_LateDataFlood: the last fifth of the batch arrives first, then the other four
// fifths: 80 % of the ticks are late behind the watermark (but within FF_STREAM_MAX_LATENESS).
func TestFault_05_LateDataFlood(t *testing.T) {
	s := newScenario(t, "5", "in-process", "Late-data flood",
		"the batch's last minute published first, then the four earlier minutes (late behind the watermark, within the max lateness)",
		"late ticks are stored and their windows recomputed (late_events{recompute}), none dropped: golden digest")
	e := newEnv(t, 3)
	p := e.start(kafkatest.Name("late"))
	check := s.bounds(p.m)
	cut := len(e.ticks) * 4 / 5
	e.publish(e.ticks[cut:])
	e.waitRows(len(e.ticks) - cut)
	e.publish(e.ticks[:cut])
	s.converge(e, now())
	s.observe("%v late ticks recomputed, %v sent to the DLQ as too late",
		promtest.ToFloat64(p.m.Late.WithLabelValues("recompute")), promtest.ToFloat64(p.m.Late.WithLabelValues("dlq")))
	if promtest.ToFloat64(p.m.Late.WithLabelValues("recompute")) == 0 {
		t.Error("no tick was handled as late; the scenario did not exercise the late path")
	}
	check()
}

// TestFault_06_PoisonFlood: 3000 malformed records (not JSON, wrong schema, invalid tick) are
// interleaved with the batch.
func TestFault_06_PoisonFlood(t *testing.T) {
	s := newScenario(t, "6", "in-process", "Malformed/poison flood",
		"3000 malformed records (1000 not JSON, 1000 wrong envelope, 1000 invalid ticks) interleaved with the batch",
		"every poison record goes to market.invalid with its reason and never blocks the partition: golden digest, DLQ count exact")
	e := newEnv(t, 3)
	p := e.start(kafkatest.Name("poison"))
	check := s.bounds(p.m)
	const poison = 3000
	var recs []*kgo.Record
	for i := range poison {
		var v []byte
		switch i % 3 {
		case 0:
			v = []byte("{not json")
		case 1:
			v = fmt.Appendf(nil, `{"event_id":"p-%d","event_type":"unknown.thing","payload":{}}`, i)
		default:
			at := e.spec.Start.Add(time.Second).Format(time.RFC3339Nano)
			v = fmt.Appendf(nil, `{"event_id":"p-%d","event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":"ACME",`+
				`"payload":{"event_id":"p-%d","symbol":"ACME","event_time":%q,"price":-1,"size":1,"source":"synthetic","sequence":%d}}`, i, at, i, at, i)
		}
		recs = append(recs, &kgo.Record{Topic: e.topic, Key: fmt.Appendf(nil, "k%d", i%7), Value: v})
	}
	parts := chunks(e.ticks, 3)
	for i, part := range parts {
		e.publish(part)
		if err := e.kp.Produce(t.Context(), recs[i*poison/3:(i+1)*poison/3]...); err != nil {
			t.Fatal(err)
		}
	}
	s.converge(e, now())
	dlq := func() float64 { // every reason: the /stats snapshot sums them
		st, err := p.m.Snapshot()
		if err != nil {
			t.Fatal(err)
		}
		return float64(st.DLQ)
	}
	tc.WaitFor(t, func() bool { return dlq() >= poison }, settle)
	s.observe("%v poison records sent to the DLQ (%d published)", dlq(), poison)
	if dlq() != poison {
		t.Errorf("%v records in the DLQ; want exactly %d", dlq(), poison)
	}
	check()
}

// TestFault_07_RebalanceUnderLoad: a second processor joins the group a third of the way in, and
// the first leaves two thirds of the way in.
func TestFault_07_RebalanceUnderLoad(t *testing.T) {
	s := newScenario(t, "7", "in-process", "Consumer rebalance during load",
		"a second processor joins the group after a third of the batch, the first leaves after two thirds",
		"partitions move with their committed offsets; redelivered ticks are deduplicated: no loss, no double count, golden digest")
	e := newEnv(t, 6)
	group := kafkatest.Name("rebalance")
	a := e.start(group)
	check := s.bounds(a.m)
	parts := chunks(e.ticks, 3)
	e.publish(parts[0])
	e.waitRows(1)
	b := e.start(group)
	e.publish(parts[1])
	e.waitRows(len(parts[0]) + 1)
	if err := a.stop(); err != nil {
		t.Errorf("the first processor leaving: %v", err)
	}
	e.publish(parts[2])
	s.converge(e, now())
	s.observe("%v duplicates absorbed after the moves", promtest.ToFloat64(a.m.Duplicates)+promtest.ToFloat64(b.m.Duplicates))
	check()
}

// TestFault_08_ReplayDuringLiveIngest: a replay of the batch's first half runs (its own group, by
// event time) while the live processor ingests the batch.
func TestFault_08_ReplayDuringLiveIngest(t *testing.T) {
	s := newScenario(t, "8", "in-process", "Replay during live ingest",
		"replay.Service replays the batch's first half (time_range) while the live group ingests the whole batch",
		"the replay's ticks are duplicates of the live ones and its recomputations are idempotent: no double count, golden digest")
	e := newEnv(t, 3)
	live := e.start(kafkatest.Name("live"))
	check := s.bounds(live.m)
	half := len(e.ticks) / 2
	e.publish(e.ticks[:half])
	e.waitRows(half / 2)
	svc := replay.New(replay.Config{Topic: e.topic, InvalidTopic: e.invalid, MaxEventsPerSec: 5000,
		Pipeline: processor.Config{BatchSize: 500, BatchMaxWait: 100 * time.Millisecond, AllowedLateness: domain.DefaultAllowedLateness,
			MaxLateness: 10 * time.Minute, QueueDepth: queueDepth, DecodeWorkers: 2, PersistWorkers: 2,
			CommitInterval: 200 * time.Millisecond, ShutdownTimeout: 10 * time.Second},
		Aggregator: aggregator.Config{ProvisionalInterval: 200 * time.Millisecond, AllowedLateness: domain.DefaultAllowedLateness, MaxDirty: 100_000},
	}, replay.Deps{Pool: e.pool, Kafka: e.k.Config(), Registry: e.reg, Clock: clock.Real{}})
	spec := replay.Spec{ID: "rpl-fault-" + strings.ToLower(kafkatest.Name("r")), Mode: replay.ModeTimeRange,
		FromTime: e.spec.Start, ToTime: e.spec.Start.Add(150 * time.Second), Symbols: e.spec.Symbols}
	if _, err := svc.Submit(t.Context(), spec); err != nil {
		t.Fatal(err)
	}
	var job replay.Job
	var runErr error
	var wg sync.WaitGroup
	wg.Go(func() { job, runErr = svc.Run(context.Background(), spec.ID) })
	e.publish(e.ticks[half:])
	wg.Wait()
	if runErr != nil || job.Status != replay.StatusSucceeded {
		t.Fatalf("replay: %+v, %v", job, runErr)
	}
	s.observe("replay %s read %d, wrote or found %d ticks", job.Status, job.EventsRead, job.EventsWritten)
	s.converge(e, now())
	check()
}

// TestFault_09_SlowDatabase: every database round trip of the processor takes 300 ms.
func TestFault_09_SlowDatabase(t *testing.T) {
	s := newScenario(t, "9", "in-process", "Slow database",
		"300 ms added to every database round trip of the processor while it ingests the batch",
		"the fetch pauses (backpressure) instead of buffering: queues and heap bounded, no loss, golden digest")
	e := newEnv(t, 3)
	e.proxy.SetLatency(300 * time.Millisecond)
	p := e.start(kafkatest.Name("slow"))
	check := s.bounds(p.m)
	e.publish(e.ticks)
	engaged := tc.Eventually(func() bool { return promtest.ToFloat64(p.m.Backpressure) == 1 }, settle, 50*time.Millisecond)
	_ = clock.Real{}.Sleep(t.Context(), 5*time.Second) // sample the bounds while it is slow
	e.proxy.SetLatency(0)
	s.observe("backpressure engaged while slow: %v (%v pauses)", engaged, promtest.ToFloat64(p.m.Pauses))
	s.converge(e, now())
	check()
}

// TestFault_10_PartitionSkew: the batch's three symbols on a 12-partition topic: three hot
// partitions, nine that never see a record.
func TestFault_10_PartitionSkew(t *testing.T) {
	s := newScenario(t, "10", "in-process", "Topic partition skew",
		"the batch on a 12-partition topic keyed by symbol: 3 hot partitions, 9 idle",
		"idle partitions hold nothing back (no commit, no watermark stall): golden digest, every hot partition fully committed")
	e := newEnv(t, 12)
	group := kafkatest.Name("skew")
	p := e.start(group)
	check := s.bounds(p.m)
	e.publish(e.ticks)
	s.converge(e, now())
	adm, err := kafka.NewAdmin(e.k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	var hot, behind int
	tc.WaitFor(t, func() bool {
		hot, behind = 0, 0
		ends, err := adm.ListEndOffsets(t.Context(), e.topic)
		if err != nil {
			return false
		}
		committed, err := adm.FetchOffsets(t.Context(), group)
		if err != nil {
			return false
		}
		ends.Each(func(o kadm.ListedOffset) {
			if o.Offset == 0 {
				return
			}
			hot++
			if c, ok := committed.Lookup(e.topic, o.Partition); !ok || c.At < o.Offset {
				behind++
			}
		})
		return behind == 0
	}, settle)
	s.observe("%d hot partitions of 12, all committed to their end", hot)
	check()
}

// ensureTopics creates topics (3 partitions) unless they exist.
func ensureTopics(t *testing.T, k *kafkatest.Broker, topics ...string) {
	t.Helper()
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	for _, topic := range topics {
		resp, err := adm.CreateTopic(t.Context(), 3, 1, nil, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			t.Fatalf("create %s: %v", topic, err)
		}
	}
}

// process is one flowforge-processor subprocess (scenario 1).
type process struct {
	t      *testing.T
	cmd    *exec.Cmd
	addr   string
	done   chan struct{}
	mu     sync.Mutex
	queued int
	cancel context.CancelFunc
	sample sync.WaitGroup
}

// startProcess runs flowforge-processor on e's database and the broker's market.ticks as group,
// waits until it is ready and samples its /stats queue depth until it ends.
func startProcess(t *testing.T, e *env, group string) *process {
	t.Helper()
	l, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := l.Addr().String()
	_ = l.Close()
	logf, err := os.OpenFile(filepath.Join(t.TempDir(), "processor.log"), os.O_CREATE|os.O_WRONLY, 0o600) //nolint:gosec // the test's temp dir
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), processorBin) //nolint:gosec // the binary TestMain built
	cmd.Env = []string{"PATH=" + os.Getenv("PATH"), "HOME=" + os.Getenv("HOME"), "FF_ENV=test", "FF_LOG_FORMAT=text",
		"FF_MD_PG_DSN=" + e.dsn, "FF_KAFKA_BROKERS=" + strings.Join(e.k.Brokers, ","), "FF_STREAM_GROUP=" + group,
		"FF_PROCESSOR_HTTP_ADDR=" + addr, "FF_STREAM_SESSION_TIMEOUT=6s", "FF_STREAM_PROVISIONAL_INTERVAL=500ms",
		"FF_STREAM_COMMIT_INTERVAL=500ms"}
	cmd.Stdout, cmd.Stderr = logf, logf
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &process{t: t, cmd: cmd, addr: addr, done: make(chan struct{})}
	go func() { _ = cmd.Wait(); _ = logf.Close(); close(p.done) }()
	t.Cleanup(func() { p.kill() })
	client := &http.Client{Timeout: time.Second}
	get := func(path string) (*http.Response, error) {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "http://"+addr+path, nil)
		if err != nil {
			return nil, err
		}
		return client.Do(req)
	}
	tc.WaitFor(t, func() bool {
		resp, err := get("/readyz")
		if err != nil {
			return false
		}
		_ = resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	}, time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	p.cancel = cancel
	p.sample.Go(func() {
		for ctx.Err() == nil {
			if resp, err := get("/stats"); err == nil {
				var st processor.Stats
				if json.NewDecoder(resp.Body).Decode(&st) == nil {
					p.mu.Lock()
					p.queued = max(p.queued, int(st.QueuedBatches))
					p.mu.Unlock()
				}
				_ = resp.Body.Close()
			}
			_ = clock.Real{}.Sleep(ctx, 100*time.Millisecond) // sampling, not synchronizing
		}
	})
	return p
}

func (p *process) peakQueued() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.queued
}

// kill sends SIGKILL and waits for the exit; it reports whether the process was running.
func (p *process) kill() bool {
	p.cancel()
	p.sample.Wait()
	select {
	case <-p.done:
		return false
	default:
	}
	_ = p.cmd.Process.Kill()
	<-p.done
	return true
}

// term stops the process with SIGTERM (a graceful drain) and returns its exit error.
func (p *process) term() error {
	p.cancel()
	p.sample.Wait()
	if err := p.cmd.Process.Signal(syscall.SIGTERM); err != nil {
		return err
	}
	select {
	case <-p.done:
	case <-time.After(30 * time.Second):
		return errors.New("still running 30 s after SIGTERM")
	}
	if s := p.cmd.ProcessState; s != nil && !s.Success() {
		return fmt.Errorf("exit %s", s)
	}
	return nil
}
