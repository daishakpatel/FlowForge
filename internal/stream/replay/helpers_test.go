package replay

import (
	"errors"
	"maps"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/daishakpatel/flowforge/internal/config"
)

// TestConfigFrom_ProcessesLikeTheLiveRun (05.07, 10.01): a replay takes the live processor's
// stream settings, so it computes the same windows the live run did.
func TestConfigFrom_ProcessesLikeTheLiveRun(t *testing.T) {
	t.Parallel()
	var rc config.Replay
	rc.MaxEventsPerSec, rc.BatchSize, rc.BatchMaxWait = 700, 250, 150*time.Millisecond
	rc.AllowedLateness, rc.MaxLateness, rc.KeepRaw = 30*time.Second, 10*time.Minute, "true"
	rc.QueueDepth, rc.DecodeWorkers, rc.PersistWorkers = 3, 2, 5
	rc.CommitInterval, rc.ShutdownTimeout = time.Second, 20*time.Second
	rc.ProvisionalInterval, rc.DirtyMax = 5*time.Second, 1234

	c := ConfigFrom(rc, "market.ticks")
	p, a := c.Pipeline, c.Aggregator
	if c.Topic != "market.ticks" || c.InvalidTopic == "" || c.MaxEventsPerSec != 700 {
		t.Errorf("topics and rate %+v", c)
	}
	if p.BatchSize != 250 || p.BatchMaxWait != 150*time.Millisecond || p.AllowedLateness != 30*time.Second ||
		p.MaxLateness != 10*time.Minute || !p.KeepRaw || p.QueueDepth != 3 || p.DecodeWorkers != 2 ||
		p.PersistWorkers != 5 || p.CommitInterval != time.Second || p.ShutdownTimeout != 20*time.Second {
		t.Errorf("pipeline %+v; want the live stream settings", p)
	}
	if a.ProvisionalInterval != 5*time.Second || a.AllowedLateness != 30*time.Second || a.MaxDirty != 1234 {
		t.Errorf("aggregator %+v; want the live aggregation settings", a)
	}
	if rc.KeepRaw = "false"; ConfigFrom(rc, "t").Pipeline.KeepRaw {
		t.Error(`FF_STREAM_KEEP_RAW=false kept raw ticks`)
	}
}

// TestSpec_GroupIsTheReplaysOwn (05.07): the group keys the replay's own ingest state, never the
// live group's.
func TestSpec_GroupIsTheReplaysOwn(t *testing.T) {
	t.Parallel()
	if g := (Spec{ID: "r-42"}).Group(); g != "flowforge-replay-r-42" {
		t.Errorf("group %q", g)
	}
}

// TestEqualJSONAndUTC (05.07): re-submitting a replay id compares specs as stored (JSON), so the
// same instant in another zone is the same spec and any other field change is not.
func TestEqualJSONAndUTC(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 12, 1, 9, 0, 0, 0, time.FixedZone("EST", -5*3600))
	if !utc(time.Time{}).IsZero() || utc(at).Location() != time.UTC || !utc(at).Equal(at) {
		t.Fatal("utc must keep the zero time and move any other instant to UTC")
	}
	a := Spec{ID: "r", Mode: ModeTimestamp, FromTime: utc(at)}
	b := a
	b.FromTime = utc(at.In(time.FixedZone("CET", 3600)))
	if same, err := equalJSON(a, b); err != nil || !same {
		t.Errorf("same instant, other zone: equal=%v err=%v; want equal", same, err)
	}
	b.Symbols = []string{"AAPL"}
	if same, err := equalJSON(a, b); err != nil || same {
		t.Errorf("different symbols: equal=%v err=%v; want different", same, err)
	}
}

// TestListed_FlattensOneTopicsOffsets (05.07): partition offsets by partition; a partition error
// or a request error fails the whole listing rather than resolving a partial range.
func TestListed_FlattensOneTopicsOffsets(t *testing.T) {
	t.Parallel()
	ok := kadm.ListedOffsets{"t": {0: {Topic: "t", Partition: 0, Offset: 5}, 2: {Topic: "t", Partition: 2, Offset: 9}}}
	got, err := listed(ok, nil)
	if err != nil || !maps.Equal(got, map[int32]int64{0: 5, 2: 9}) {
		t.Errorf("listed = %v, %v; want {0:5 2:9}", got, err)
	}
	down := errors.New("broker down")
	if _, err := listed(nil, down); !errors.Is(err, down) {
		t.Errorf("request error %v; want it returned", err)
	}
	bad := kadm.ListedOffsets{"t": {0: {Topic: "t", Partition: 0, Offset: 5}, 1: {Topic: "t", Partition: 1, Err: down}}}
	if got, err := listed(bad, nil); !errors.Is(err, down) || got != nil {
		t.Errorf("partition error: %v, %v; want the error and no offsets", got, err)
	}
}
