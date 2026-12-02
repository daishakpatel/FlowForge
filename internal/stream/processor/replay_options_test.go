package processor_test

import (
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/stream/domain"
)

// TestPipeline_KeepSkipsFilteredTicksButCommitsTheirOffsets (05.07): a tick Keep rejects is not
// stored, not sent to the DLQ and marks no window, yet its offset is committed like any other.
func TestPipeline_KeepSkipsFilteredTicksButCommitsTheirOffsets(t *testing.T) {
	t.Parallel()
	at := now.Add(-time.Minute)
	h := newHarness(t, []*kgo.Record{
		rec(0, 0, tickValue("a", "ACME", "10", at, 1)),
		rec(0, 1, tickValue("b", "OTHER", "10", at, 1)),
		rec(0, 2, tickValue("c", "ACME", "11", at, 1)),
	})
	cfg := baseConfig()
	cfg.Keep = func(t domain.Tick) bool { return t.Symbol == "ACME" }
	h.run(t, cfg, 3)
	if len(h.store.rows) != 2 || len(h.dlq.recs) != 0 {
		t.Fatalf("stored %d, DLQ %d; want 2 and 0", len(h.store.rows), len(h.dlq.recs))
	}
	if len(h.sink.ws) == 0 {
		t.Fatal("no window marked dirty")
	}
	for _, w := range h.sink.ws {
		if w.Symbol != "ACME" {
			t.Errorf("filtered symbol %s marked dirty", w.Symbol)
		}
	}
}

// TestPipeline_KeptTicksSeeTheWatermarkOfFilteredOnes (05.07 review): a filtered tick still
// advances its partition's watermark, as it did live, so a kept tick behind it is judged too late
// exactly as the live run judged it.
func TestPipeline_KeptTicksSeeTheWatermarkOfFilteredOnes(t *testing.T) {
	t.Parallel()
	h := newHarness(t, []*kgo.Record{
		rec(0, 0, tickValue("a", "ACME", "10", now.Add(-time.Minute), 1)),    // filtered; sets the watermark
		rec(0, 1, tickValue("b", "BETA", "10", now.Add(-20*time.Minute), 1)), // 19 min behind: too late live
	})
	cfg := baseConfig()
	cfg.Keep = func(t domain.Tick) bool { return t.Symbol == "BETA" }
	h.run(t, cfg, 2)
	if len(h.store.rows) != 0 || len(h.dlq.recs) != 1 {
		t.Fatalf("stored %d, DLQ %d; want the BETA tick rejected as too late, as live", len(h.store.rows), len(h.dlq.recs))
	}
	if reason, _ := dlqPayload(t, h.dlq.recs[0]); reason != string(domain.ReasonTooLate) {
		t.Errorf("DLQ reason %s; want too_late", reason)
	}
}

// TestPipeline_ReplayJudgesTimeChecksAtTheRecordTimestamp (05.07): live, a tick far ahead of the
// clock is future_timestamp; in replay its record's timestamp (when it was produced) is "now", so
// a tick that was valid when produced stays valid however much later it is replayed, and one that
// was not stays rejected.
func TestPipeline_ReplayJudgesTimeChecksAtTheRecordTimestamp(t *testing.T) {
	t.Parallel()
	produced := now.Add(time.Hour) // the clock is an hour behind the record: a "future" tick live
	for _, replay := range []bool{false, true} {
		ok := rec(0, 0, tickValue("ok", "ACME", "10", produced, 1))
		ok.Timestamp = produced
		ahead := rec(0, 1, tickValue("ahead", "ACME", "10", produced.Add(time.Minute), 1))
		ahead.Timestamp = produced
		h := newHarness(t, []*kgo.Record{ok, ahead})
		cfg := baseConfig()
		cfg.Replay = replay
		h.run(t, cfg, 2)
		wantStored := 0
		if replay {
			wantStored = 1
		}
		if len(h.store.rows) != wantStored || len(h.dlq.recs) != 2-wantStored {
			t.Errorf("replay=%v: stored %d, DLQ %d; want %d and %d", replay, len(h.store.rows), len(h.dlq.recs), wantStored, 2-wantStored)
		}
	}
}
