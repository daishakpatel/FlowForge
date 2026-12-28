//go:build e2e && load

package e2e

// The 09.03 streaming load scenarios: L5a sustained ingest at 5,000 events/s with end-to-end
// freshness, and L5b a 1,000,000-event backlog drained and then replayed by a new consumer
// group, with the stored aggregates checked against the digest of the generated ticks both times.
// One flowforge-processor (as shipped) consumes market.ticks with 6 partitions into TimescaleDB.

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shopspring/decimal"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/obs"
	"github.com/daishakpatel/flowforge/internal/stream/digest"
	"github.com/daishakpatel/flowforge/internal/stream/domain"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
	"github.com/daishakpatel/flowforge/pkg/events"
	"github.com/daishakpatel/flowforge/test/load"
)

// streamPartitions is §6.1's "1 instance, 6 partitions".
const streamPartitions = 6

// benchSymbols are the 20 symbols the generated ticks spread over (keyed by symbol, so across
// all 6 partitions).
var benchSymbols = func() []string {
	var out []string
	for i := range 20 {
		out = append(out, "BN"+string(rune('A'+i)))
	}
	return out
}()

// streamBench is one processor on its own broker and TimescaleDB, plus a producer the test owns.
type streamBench struct {
	h   *Harness
	md  *marketData
	pub *producer.Producer
}

func newStreamBench(t *testing.T, env map[string]string) *streamBench {
	t.Helper()
	h := benchHarness(t)
	h.Env = merge(h.Env, env)
	k := kafkatest.Start(t)
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	// The broker is shared by the test binary and the processor's topic is fixed, so every rep
	// starts from an empty market.ticks with 6 partitions (before startMarketData's 3): no rep
	// consumes another's ticks, whose event times would move its watermark.
	if _, err := adm.DeleteTopic(t.Context(), producer.TopicTicks); err != nil && !errors.Is(err, kerr.UnknownTopicOrPartition) {
		t.Fatal(err) // a fresh broker has no topic to delete
	}
	var lastErr error
	created := testutil.Eventually(func() bool { // a deleted topic takes a moment to go
		resp, err := adm.CreateTopic(t.Context(), streamPartitions, 1, nil, producer.TopicTicks)
		if err == nil {
			err = resp.Err
		}
		lastErr = err
		return err == nil
	}, time.Minute, 200*time.Millisecond)
	adm.Close()
	if !created {
		t.Fatalf("recreate %s: %v", producer.TopicTicks, lastErr)
	}
	md := h.startMarketData(k)
	kp, err := kafka.NewProducer(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { // t.Context() is already cancelled when cleanups run
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		kp.Close(ctx)
	})
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	m, err := producer.NewMetrics(obs.NewRegistry())
	if err != nil {
		t.Fatal(err)
	}
	return &streamBench{h: h, md: md, pub: producer.New(kp, reg, clock.Real{}, m, producer.Options{})}
}

func (b *streamBench) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := b.md.pool.QueryRow(t.Context(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// L5a — §6.1 "Stream throughput (processor, 1 instance, 6 partitions) ≥ 5,000 events/s end-to-end
// to Timescale", live: ticks stamped with the time they are sent, 50 every 10 ms (5,000/s), for
// the warm-up plus the window. events_per_s is the rows stored inside the window per second;
// freshness is each row's ingested_at - event_time.
func TestLoad_L5a_StreamSustained(t *testing.T) {
	const batches, perBatch = 100, 50
	// Variants: the shipped worker counts (2 decode, 4 persist; the one §6.1 judges), and one decode
	// and one persist worker per partition, which shows whether sharing workers is what limits it.
	reps(t, "L5a", "Stream: 5,000 ticks/s live into one processor (6 partitions), freshness",
		[]map[string]any{{"stream_workers": "default"}, {"stream_workers": "6"}},
		func(t *testing.T, s load.Settings, v map[string]any) load.Run {
			var env map[string]string
			if v["stream_workers"] == "6" {
				env = map[string]string{"FF_STREAM_DECODE_WORKERS": "6", "FF_STREAM_PERSIST_WORKERS": "6"}
			}
			b := newStreamBench(t, env)
			var seq, failed atomic.Int64
			w0 := time.Now().Add(s.Warmup)
			done := profiles(t, s, "L5a", w0, b.md.processor)
			st := load.Open(t.Context(), batches, s.Warmup+s.Duration, 64, func(at time.Time) { // Publish waits for the acks
				ticks := make([]domain.Tick, perBatch)
				for j := range ticks {
					n := seq.Add(1)
					ticks[j] = domain.Tick{EventID: fmt.Sprintf("l5a-%d", n), Symbol: benchSymbols[n%int64(len(benchSymbols))],
						Price: decimal.New(10000+n%500, -2), Size: decimal.NewFromInt(1 + n%9), Source: "bench", Seq: n,
						EventTime: at.Add(time.Duration(j) * 200 * time.Microsecond).UTC()}
				}
				if _, err := b.pub.Publish(t.Context(), ticks); err != nil {
					failed.Add(1)
				}
			})
			done()
			w1 := w0.Add(s.Duration)
			sent := `FROM market_ticks WHERE event_time >= $1 AND event_time < $2`
			want := int(float64(batches*perBatch) * s.Duration.Seconds())
			caughtUp := testutil.Eventually(func() bool { return b.count(t, `SELECT count(*) `+sent, w0, w1) >= want }, 2*time.Minute, time.Second)
			var n int64
			var q []float64
			err := b.md.pool.QueryRow(t.Context(), `SELECT count(*), `+fmt.Sprintf(quantiles, `extract(epoch FROM ingested_at - event_time)::float8 * 1000`)+` `+sent, w0, w1).Scan(&n, &q)
			if err != nil || len(q) < 4 {
				t.Fatalf("freshness: %v", err)
			}
			// Per Kafka partition: symbols hash unevenly over the 6 partitions, so one partition can
			// fall behind while the rest stay fresh.
			var pMin, pMax float64
			var hot int64
			if err := b.md.pool.QueryRow(t.Context(), `SELECT min(p95), max(p95), (array_agg(kafka_partition ORDER BY p95 DESC))[1] FROM (
				SELECT kafka_partition, percentile_disc(0.95) WITHIN GROUP (ORDER BY extract(epoch FROM ingested_at - event_time)::float8 * 1000) AS p95
				`+sent+` GROUP BY kafka_partition) x`, w0, w1).Scan(&pMin, &pMax, &hot); err != nil {
				t.Fatalf("freshness by partition: %v", err)
			}
			m := map[string]float64{
				"freshness_p95_ms_best_partition": pMin, "freshness_p95_ms_worst_partition": pMax, "worst_partition": float64(hot),
				"events_per_s":         load.Rate(b.count(t, `SELECT count(*) FROM market_ticks WHERE ingested_at >= $1 AND ingested_at < $2`, w0, w1), s.Duration),
				"events_offered_per_s": batches * perBatch, "freshness_n": float64(n),
				"freshness_p50_ms": q[0], "freshness_p95_ms": q[1], "freshness_p99_ms": q[2], "freshness_max_ms": q[3],
				"stored_of_sent_in_window": float64(n) / float64(want),
			}
			r := result(map[string]any{"partitions": streamPartitions, "processors": 1, "symbols": len(benchSymbols), "ticks_per_s": batches * perBatch, "batch": perBatch}, m, st, failed.Load())
			if !caughtUp {
				r.Notes = strings.TrimPrefix(r.Notes+"; the window's ticks were not all stored 2 minutes after the last was sent", "; ")
			}
			return r
		})
}

// L5b — §6.1 "Replay of 1 M events: completes; final aggregates identical to clean run", and the
// processor's capacity: 1,000,000 generated ticks are published while it is stopped, then it
// drains them (rows stored per second until every tick is stored and no window is dirty); the
// stored windows' digest must equal digest.FromTicks of the ticks. Then a second processor in a
// new consumer group replays the whole topic over the same tables (every tick is a duplicate),
// and the digest must be unchanged.
func TestLoad_L5b_MillionEventsAndReplay(t *testing.T) {
	const rate = 2000 // ticks per second of event time: 100 s of it per 200,000-tick chunk
	reps(t, "L5b", "Stream: a 1,000,000-tick backlog (FF_BENCH_EVENTS) drained by one processor, then replayed by a new group", nil,
		func(t *testing.T, s load.Settings, _ map[string]any) load.Run {
			b := newStreamBench(t, nil)
			b.h.Stop(b.md.processor)
			base := time.Now().UTC().Add(-3 * time.Hour).Truncate(time.Hour)
			var all []domain.Tick
			for i := 0; len(all) < s.Events; i++ {
				perChunk := min(marketdata.MaxBatchTicks, s.Events-len(all))
				spec := marketdata.GenerateSpec{BatchID: fmt.Sprintf("l5b-%d", i), Seed: uint64(i + 1), Symbols: benchSymbols, Rate: rate, Count: perChunk,
					Start: base.Add(time.Duration(i*marketdata.MaxBatchTicks/rate) * time.Second)}
				ticks, err := spec.Ticks(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				all = append(all, ticks...)
			}
			rows, err := digest.FromTicks(all, base)
			if err != nil {
				t.Fatal(err)
			}
			want := digest.Sum(rows)
			published := time.Now()
			for i := 0; i < len(all); i += 500 {
				if _, err := b.pub.Publish(t.Context(), all[i:min(i+500, len(all))]); err != nil {
					t.Fatal(err)
				}
			}
			publishS := time.Since(published).Seconds()
			end := all[len(all)-1].EventTime.Add(10 * time.Minute)
			stored := func() string {
				ws, err := digest.Read(t.Context(), b.md.pool, benchSymbols, base, end, base)
				if err != nil {
					t.Fatal(err)
				}
				return digest.Sum(ws)
			}
			settled := func() bool {
				return b.count(t, `SELECT count(*) FROM market_ticks`) == len(all) && b.count(t, `SELECT count(*) FROM market_dirty_windows`) == 0
			}
			start := time.Now()
			b.h.Restart(b.md.processor)
			if !testutil.Eventually(settled, 30*time.Minute, time.Second) {
				t.Fatalf("not drained after 30 minutes: %d of %d ticks stored", b.count(t, `SELECT count(*) FROM market_ticks`), len(all))
			}
			drain := time.Since(start)
			clean := stored()
			b.h.Stop(b.md.processor)

			replay := b.replayProcessor(t)
			start = time.Now()
			if !testutil.Eventually(func() bool {
				return counter(replay, "flowforge_stream_duplicates_total") >= float64(len(all)) && settled()
			}, 30*time.Minute, time.Second) {
				t.Fatalf("replay not done after 30 minutes: %v duplicates", counter(replay, "flowforge_stream_duplicates_total"))
			}
			replayed := time.Since(start)
			after := stored()
			m := map[string]float64{
				"events": float64(len(all)), "publish_s": publishS, "drain_s": drain.Seconds(), "drain_events_per_s": load.Rate(len(all), drain),
				"replay_s": replayed.Seconds(), "replay_events_per_s": load.Rate(len(all), replayed),
				"clean_digest_match": bool01(clean == want), "replay_digest_match": bool01(after == want),
			}
			r := load.Run{Params: map[string]any{"events": len(all), "partitions": streamPartitions, "processors": 1, "symbols": len(benchSymbols)},
				Metrics: m, Valid: clean == want && after == want}
			if !r.Valid {
				r.Notes = fmt.Sprintf("digest: generated %s, clean run %s, after replay %s", want[:12], clean[:12], after[:12])
			}
			return r
		})
}

// replayProcessor starts a second processor like the first but in a new consumer group, which
// reads market.ticks from the earliest offset.
func (b *streamBench) replayProcessor(t *testing.T) *Proc {
	t.Helper()
	env := map[string]string{}
	for _, kv := range b.md.processor.env {
		k, v, _ := strings.Cut(kv, "=")
		if strings.HasPrefix(k, "FF_") {
			env[k] = v
		}
	}
	addr := freeAddr(t)
	env["FF_STREAM_GROUP"], env["FF_PROCESSOR_HTTP_ADDR"] = b.md.group+"-replay", addr
	return b.h.start("processor-replay", "flowforge-processor", addr, env)
}

// counter sums a counter's series in p's /metrics (0 when unreachable).
func counter(p *Proc, name string) float64 {
	resp, err := http.Get("http://" + p.httpAddr + "/metrics") //nolint:gosec,noctx // the harness's own process
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	var sum float64
	sc := bufio.NewScanner(resp.Body)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, name+" ") && !strings.HasPrefix(line, name+"{") {
			continue
		}
		if v, err := strconv.ParseFloat(line[strings.LastIndexByte(line, ' ')+1:], 64); err == nil {
			sum += v
		}
	}
	return sum
}

func bool01(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
