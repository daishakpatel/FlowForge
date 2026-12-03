package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/pkg/events"
)

func event(id, run, typ string) *kgo.Record {
	return &kgo.Record{Topic: "flowforge.workflow-events", Key: []byte(run), Value: fmt.Appendf(nil,
		`{"event_id":%q,"event_type":%q,"event_version":1,"occurred_at":"2026-12-01T10:00:00Z","producer":"flowforge-scheduler",`+
			`"correlation_id":%q,"aggregate_id":%q,"payload":{"run_id":%q,"definition_id":"wf_1","status":"RUNNING"}}`,
		id, typ, run, run, run)}
}

// fakePoller hands out its batches, then reports the consumer closed; it records commits.
type fakePoller struct {
	batches   [][]*kgo.Record
	committed int
	failures  int // commits to fail first
}

func (f *fakePoller) Poll(context.Context, int) ([]*kgo.Record, error) {
	if len(f.batches) == 0 {
		return nil, kafka.ErrClosed
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return b, nil
}

func (f *fakePoller) Commit(_ context.Context, recs ...*kgo.Record) error {
	if f.failures > 0 {
		f.failures--
		return errors.New("coordinator moved")
	}
	f.committed += len(recs)
	return nil
}

// TestTail_PrintsEachEventOnceAndCommits: events print in arrival order, a redelivered event_id
// is skipped, an invalid record is reported (not printed) without stopping the tail, and every
// handled batch is committed.
func TestTail_PrintsEachEventOnceAndCommits(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	p := &fakePoller{batches: [][]*kgo.Record{
		{event("evt_1", "run_1", "run.started"), event("evt_2", "run_1", "run.succeeded")},
		{event("evt_1", "run_1", "run.started"), {Topic: "flowforge.task-events", Value: []byte("{oops")}},
	}}
	var out, errOut bytes.Buffer
	d := kafkapub.NewDeduper(100)
	if err := tail(t.Context(), p, reg, d, &out, &errOut, false); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "run.started") || !strings.Contains(lines[1], "run.succeeded") ||
		!strings.Contains(lines[0], "run_1") || !strings.Contains(lines[0], "evt_1") {
		t.Fatalf("printed %q; want run.started then run.succeeded of run_1, once each", out.String())
	}
	if d.Duplicates() != 1 || !strings.Contains(errOut.String(), "invalid") || p.committed != 4 {
		t.Errorf("duplicates %d, stderr %q, committed %d; want 1, an invalid-record note, 4", d.Duplicates(), errOut.String(), p.committed)
	}
}

// TestTail_SurvivesAFailedCommit (05.08 review): a failed commit only means the batch may come
// again; the tail reports it and goes on.
func TestTail_SurvivesAFailedCommit(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	p := &fakePoller{failures: 1, batches: [][]*kgo.Record{{event("evt_1", "run_1", "run.started")}, {event("evt_2", "run_1", "run.succeeded")}}}
	var out, errOut bytes.Buffer
	if err := tail(t.Context(), p, reg, kafkapub.NewDeduper(10), &out, &errOut, false); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(out.String(), "\n"); n != 2 || !strings.Contains(errOut.String(), "coordinator moved") {
		t.Errorf("printed %d events, stderr %q; want 2 and the commit error", n, errOut.String())
	}
}

// TestTail_JSONIsOneSafeLinePerEvent (05.08 review): -json prints each envelope as one line of
// equivalent JSON with control characters escaped, since record text reaches a terminal.
func TestTail_JSONIsOneSafeLinePerEvent(t *testing.T) {
	t.Parallel()
	reg, err := events.NewRegistry()
	if err != nil {
		t.Fatal(err)
	}
	r := event("evt_1", "run_1", "run.started")
	r.Value = bytes.Replace(r.Value, []byte(`"producer":"flowforge-scheduler"`), []byte("\n  \"producer\": \"x\u009b31m\u007f\""), 1)
	var out, errOut bytes.Buffer
	p := &fakePoller{batches: [][]*kgo.Record{{r}}}
	if err := tail(t.Context(), p, reg, kafkapub.NewDeduper(10), &out, &errOut, true); err != nil {
		t.Fatal(err)
	}
	if strings.Count(out.String(), "\n") != 1 || strings.ContainsAny(out.String(), "\u009b\u007f") {
		t.Fatalf("printed %q (stderr %q); want one line without control characters", out.String(), errOut.String())
	}
	var got, want any
	if json.Unmarshal(out.Bytes(), &got) != nil || json.Unmarshal(r.Value, &want) != nil || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("printed %s is not the envelope", out.String())
	}
}
