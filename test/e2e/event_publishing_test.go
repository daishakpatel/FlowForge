//go:build e2e

package e2e

import (
	"context"
	"errors"
	"io"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/daishakpatel/flowforge/internal/events"
	"github.com/daishakpatel/flowforge/internal/events/kafkapub"
	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/outbox"
	"github.com/daishakpatel/flowforge/internal/testutil"
)

var eventTopics = []string{events.TopicWorkflowEvents, events.TopicTaskEvents}

// startKafka returns a broker with the event topics (shared by this binary's tests, which tell
// their events apart by run id).
func startKafka(t *testing.T) *kafkatest.Broker {
	t.Helper()
	k := kafkatest.Start(t)
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	for _, topic := range eventTopics {
		resp, err := adm.CreateTopic(t.Context(), 3, 1, nil, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			t.Fatalf("create %s: %v", topic, err)
		}
	}
	return k
}

// assertPublished checks, once the outbox is drained, that every event of run is on its row's
// topic at least once, keyed by the run, with matching event_ids and (deduplicated) in order: each
// task's events always. With strict, the whole run's in outbox id order too; that holds only when
// the relay starts after they are all committed, since of two overlapping transactions (parallel
// tasks) the one with the higher id may commit, and so be published, first.
func assertPublished(h *Harness, k *kafkatest.Broker, run string, strict bool) {
	h.t.Helper()
	testutil.WaitFor(h.t, func() bool {
		var n int
		err := h.DB.QueryRow(h.t.Context(), `SELECT count(*) FROM outbox WHERE published_at IS NULL`).Scan(&n)
		return err == nil && n == 0
	}, 2*time.Minute)
	rows, err := h.DB.Query(h.t.Context(), `SELECT w.event_id, COALESCE(o.topic, ''), COALESCE(w.task_id, '') FROM workflow_events w LEFT JOIN outbox o USING (event_id) WHERE w.run_id = $1 ORDER BY o.id LIMIT 10000`, run)
	if err != nil {
		h.t.Fatal(err)
	}
	type ev struct{ ID, Topic, Task string }
	evs, err := pgx.CollectRows(rows, pgx.RowToStructByPos[ev])
	if err != nil {
		h.t.Fatal(err)
	}
	for _, topic := range eventTopics {
		var want []string
		task := map[string]string{}
		for _, e := range evs {
			if e.Topic == topic {
				want = append(want, e.ID)
				task[e.ID] = e.Task
			}
		}
		got := runEvents(h.t, k, topic, run, len(want))
		if !strict { // stable: keeps each task's own order
			byTask := func(a, b string) int { return strings.Compare(task[a], task[b]) }
			slices.SortStableFunc(got, byTask)
			slices.SortStableFunc(want, byTask)
		}
		if len(want) == 0 || !slices.Equal(got, want) {
			h.t.Errorf("%s: events of %s %v; want %v", topic, run, got, want)
		}
	}
	for _, e := range evs {
		if !slices.Contains(eventTopics, e.Topic) {
			h.t.Errorf("event %s has no outbox row on an event topic (%q)", e.ID, e.Topic)
		}
	}
}

// runEvents returns the distinct event_ids keyed by run on topic, in order, waiting for n.
func runEvents(t *testing.T, k *kafkatest.Broker, topic, run string, n int) []string {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(k.Brokers...), kgo.ConsumeTopics(topic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	if err != nil {
		t.Fatal(err)
	}
	defer cl.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	d := kafkapub.NewDeduper(100_000)
	var ids []string
	for len(ids) < n && ctx.Err() == nil {
		for _, r := range cl.PollFetches(ctx).Records() {
			if id, _ := kafka.Header(r, outbox.HeaderEventID); string(r.Key) == run && !d.Seen(id) {
				ids = append(ids, id)
			}
		}
	}
	return ids
}

// TestWorkflowEventsReachKafka (task 05.08 §8): with FF_EVENT_PUBLISHER=kafka, every transition
// event of a run is on its topic, with matching event_ids and in order.
func TestWorkflowEventsReachKafka(t *testing.T) {
	k := startKafka(t)
	h := New(t)
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": strings.Join(k.Brokers, ",")}
	h.StartAll(2, 1)
	r := h.StartRun(h.CreateWorkflow(fixture("diamond")), nil)
	h.mustStatus("run", h.WaitRun(r.ID, runTimeout).Status, "SUCCEEDED")
	assertPublished(h, k, r.ID, false)
	h.AssertHealthy()
}

// TestKafkaOutageDoesNotAffectWorkflows (§8, master spec §6.2): with Kafka unreachable a run still
// succeeds, the backlog shows in the metrics, and the scheduler stops gracefully; restarted with
// Kafka reachable, it publishes everything, in order.
func TestKafkaOutageDoesNotAffectWorkflows(t *testing.T) {
	k := startKafka(t)
	h := New(t)
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": "127.0.0.1:1"}
	_, sched, _ := h.StartAll(2, 1)
	r := h.StartRun(h.CreateWorkflow(fixture("diamond")), nil)
	h.mustStatus("run", h.WaitRun(r.ID, runTimeout).Status, "SUCCEEDED")
	testutil.WaitFor(t, func() bool { return gauge(t, sched, "flowforge_outbox_backlog") > 0 }, time.Minute)
	h.Stop(sched) // fails the test if the outage blocks the shutdown

	sched.env = append(sched.env, "FF_KAFKA_BROKERS="+strings.Join(k.Brokers, ",")) // the last value wins
	h.Restart(sched)
	assertPublished(h, k, r.ID, true)
	h.AssertHealthy()
}

// gauge reads one unlabelled metric of p.
func gauge(t *testing.T, p *Proc, name string) float64 {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, "http://"+p.httpAddr+"/metrics", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req) //nolint:gosec // G704: the harness's own process
	if err != nil {
		return 0
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return 0
	}
	m := regexp.MustCompile(`(?m)^` + name + ` (\S+)$`).FindSubmatch(body)
	if m == nil {
		return 0
	}
	v, _ := strconv.ParseFloat(string(m[1]), 64) // Prometheus text is a float
	return v
}
