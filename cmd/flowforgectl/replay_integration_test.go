//go:build integration

package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/clock"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/testutil"
)

// TestCLI_ReplayStartStatusCancel drives `flowforgectl replay` end to end (task 05.07 §9): start
// runs a job to success, status shows it, cancel of a finished job leaves it as it is, and an
// unknown id is an error (exit 1).
func TestCLI_ReplayStartStatusCancel(t *testing.T) {
	t.Parallel()
	k := kafkatest.Start(t)
	topic := k.Topic(t, 2)
	db := testutil.NewTimescale(t)
	if err := testutil.ApplyMigrations(t, db.DSN, "marketdata"); err != nil {
		t.Fatal(err)
	}
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...))
	if err != nil {
		t.Fatal(err)
	}
	at := clock.Real{}.Now().UTC().Add(-time.Hour)
	var recs []*kgo.Record
	for i := range 30 {
		ts := at.Add(time.Duration(i) * time.Second).Format(time.RFC3339Nano)
		recs = append(recs, &kgo.Record{Topic: topic, Key: []byte("ACME"), Value: fmt.Appendf(nil,
			`{"event_id":"e%d","event_type":"market.tick","event_version":1,"occurred_at":%q,"producer":"t","correlation_id":"c","aggregate_id":"ACME",`+
				`"payload":{"event_id":"e%d","symbol":"ACME","event_time":%q,"price":10,"size":1,"source":"synthetic","sequence":%d}}`, i, ts, i, ts, i)})
	}
	if err := cl.ProduceSync(t.Context(), recs...).FirstErr(); err != nil {
		t.Fatal(err)
	}
	cl.Close()
	env := map[string]string{"FF_MD_PG_DSN": db.DSN, "FF_KAFKA_BROKERS": strings.Join(k.Brokers, ",")}
	ctl := func(args ...string) (int, map[string]any, string) {
		var out, errb bytes.Buffer
		code := run(t.Context(), append([]string{"-o", "json"}, args...), func(key string) string { return env[key] }, &out, &errb)
		var job map[string]any
		_ = json.Unmarshal(out.Bytes(), &job) // empty on errors
		return code, job, errb.String()
	}

	code, job, stderr := ctl("replay", "start", "--id", "cli-1", "--mode", "offset", "--from-offset", "0", "--topic", topic)
	if code != 0 || job["status"] != "succeeded" || job["events_read"] != float64(30) || job["events_written"] != float64(30) {
		t.Fatalf("start: exit %d, job %v, stderr %q; want succeeded with 30 read and written", code, job, stderr)
	}
	if code, job, _ = ctl("replay", "status", "cli-1"); code != 0 || job["status"] != "succeeded" {
		t.Errorf("status: exit %d, job %v", code, job)
	}
	if code, job, _ = ctl("replay", "cancel", "cli-1"); code != 0 || job["status"] != "succeeded" {
		t.Errorf("cancel of a finished job: exit %d, job %v; want it unchanged", code, job)
	}
	if code, _, stderr = ctl("replay", "status", "nope"); code != 1 || !strings.Contains(stderr, "not found") {
		t.Errorf("status of an unknown id: exit %d, stderr %q; want 1, not found", code, stderr)
	}
}
