//go:build e2e

package e2e

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/twmb/franz-go/pkg/kerr"

	"github.com/daishakpatel/flowforge/internal/kafka"
	"github.com/daishakpatel/flowforge/internal/kafka/kafkatest"
	"github.com/daishakpatel/flowforge/internal/stream/aggregator"
	"github.com/daishakpatel/flowforge/internal/stream/producer"
	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/internal/worker/handlers/marketdata"
)

// repoFile is a path from the repository root.
func repoFile(rel string) string {
	_, file, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(file), "..", "..", rel)
}

// marketData is the streaming side of a market-data test: its own TimescaleDB, the market topics
// (on the binary's shared broker) and flowforge-processor as a subprocess in its own group.
type marketData struct {
	pool      *pgxpool.Pool
	processor *Proc
	group     string
	readyURL  string
}

// startMarketData starts the streaming side and sets the workers' market-data settings and the
// schedulers' Kafka event publisher. Start it before the workers and the scheduler.
func (h *Harness) startMarketData(k *kafkatest.Broker) *marketData {
	h.t.Helper()
	ts := testutil.NewTimescale(h.t)
	if err := testutil.ApplyMigrations(h.t, ts.DSN, "marketdata"); err != nil {
		h.t.Fatal(err)
	}
	pool, err := pgxpool.New(h.t.Context(), ts.DSN)
	if err != nil {
		h.t.Fatal(err)
	}
	h.t.Cleanup(pool.Close)
	adm, err := kafka.NewAdmin(k.Config())
	if err != nil {
		h.t.Fatal(err)
	}
	defer adm.Close()
	for _, topic := range []string{producer.TopicTicks, producer.TopicInvalid, aggregator.TopicAggregates} {
		resp, err := adm.CreateTopic(h.t.Context(), 3, 1, nil, topic)
		if err == nil {
			err = resp.Err
		}
		if err != nil && !errors.Is(err, kerr.TopicAlreadyExists) {
			h.t.Fatalf("create %s: %v", topic, err)
		}
	}
	brokers := strings.Join(k.Brokers, ",")
	md := &marketData{pool: pool, group: kafkatest.Name("md-e2e")}
	addr := freeAddr(h.t)
	md.readyURL = "http://" + addr + "/readyz"
	md.processor = h.start("processor", "flowforge-processor", addr, map[string]string{
		"FF_MD_PG_DSN": ts.DSN, "FF_KAFKA_BROKERS": brokers, "FF_STREAM_GROUP": md.group,
		"FF_PROCESSOR_HTTP_ADDR": addr, "FF_STREAM_SESSION_TIMEOUT": "6s",
	})
	h.WorkerEnv = map[string]string{"FF_MD_PG_DSN": ts.DSN, "FF_KAFKA_BROKERS": brokers, "FF_STREAM_GROUP": md.group,
		"FF_PROCESSOR_READY_URL": md.readyURL}
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": brokers}
	return md
}

// createFromYAML registers workflows/<file> through flowforgectl (YAML → JSON) and returns its id.
func (h *Harness) createFromYAML(file string) string {
	h.t.Helper()
	code, out, errOut := h.CLI("-o", "json", "workflows", "create", "-f", repoFile(filepath.Join("workflows", file)))
	if code != 0 {
		h.t.Fatalf("flowforgectl workflows create %s: exit %d: %s", file, code, errOut)
	}
	var wf struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal([]byte(out), &wf); err != nil || wf.ID == "" {
		h.t.Fatalf("flowforgectl output %q: %v", out, err)
	}
	return wf.ID
}

func (h *Harness) mustTaskStatuses(runID string, want map[string]string) {
	h.t.Helper()
	for key, status := range want {
		h.mustStatus(key, h.Task(runID, key).Status, status)
	}
}

// TestMarketDataWorkflow_SucceedsAndMatchesTheGolden (05.10 §8): market-data-hourly runs through
// FlowForge against a live processor; the run succeeds, the stored windows' digest equals the
// committed golden one, and the run's events are on Kafka.
func TestMarketDataWorkflow_SucceedsAndMatchesTheGolden(t *testing.T) {
	h := New(t)
	k := startKafka(t)
	h.startMarketData(k)
	h.StartAPI()
	h.StartScheduler()
	h.StartWorker("worker-1", 4)
	run := h.StartRun(h.createFromYAML("market-data-hourly.yaml"), nil)
	r := h.WaitRun(run.ID, 5*time.Minute, terminalRun...)
	h.mustStatus("run "+run.ID+" ("+h.describe(run.ID)+")", r.Status, "SUCCEEDED")
	h.mustTaskStatuses(run.ID, map[string]string{
		"ensure_processor": "SUCCEEDED", "generate_ticks": "SUCCEEDED", "wait_for_catchup": "SUCCEEDED",
		"quality_check": "SUCCEEDED", "publish_summary": "SUCCEEDED", "ai_investigation": "SKIPPED", "notify": "SKIPPED",
	})
	golden, err := os.ReadFile(repoFile("testdata/golden/market-data-hourly.sha256"))
	if err != nil {
		t.Fatal(err)
	}
	var sum marketdata.SummaryResult
	if err := json.Unmarshal(h.Task(run.ID, "publish_summary").Result, &sum); err != nil {
		t.Fatal(err)
	}
	if want := strings.TrimSpace(string(golden)); !sum.Converged || sum.Digest != want || sum.ExpectedDigest != want {
		t.Errorf("summary %+v; want converged on the golden digest %s", sum, want)
	}
	assertPublished(h, k, run.ID, false)
}

// TestMarketDataWorkflow_StallTakesTheFailureBranch (05.10 §8): the processor is stalled (frozen,
// its health check still passing: a hung consumer), so wait_for_catchup fails after its retries,
// the failure branch runs (AI_INVESTIGATION against a fake AI service, then notify) and the run
// ends NEEDS_ATTENTION with the proposal as a PENDING approval (06.06).
func TestMarketDataWorkflow_StallTakesTheFailureBranch(t *testing.T) {
	h := New(t)
	k := startKafka(t)
	md := h.startMarketData(k)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	t.Cleanup(healthy.Close)
	h.WorkerEnv["FF_PROCESSOR_READY_URL"] = healthy.URL + "/readyz"
	ai := h.startFakeAI(t) // 06.06: the failure branch's AI_INVESTIGATION reaches a fake AI service
	ai.propose(map[string]any{"action_type": "manual_check", "params": map[string]any{"check": "processor"},
		"risk": "low", "rationale": "the processor stopped consuming", "requires_approval": true})
	h.Pause(md.processor)
	t.Cleanup(func() { h.Resume(md.processor) }) // runs before the harness stops its processes
	h.StartAPI()
	h.StartScheduler()
	h.StartWorker("worker-1", 4)
	run := h.StartRun(h.createFromYAML("market-data-demo.yaml"), nil)
	r := h.WaitRun(run.ID, 4*time.Minute, terminalRun...)
	// The investigation diagnoses without remediating, so the run waits for an operator (06.06).
	h.mustStatus("run "+run.ID+" ("+h.describe(run.ID)+")", r.Status, "NEEDS_ATTENTION")
	h.mustTaskStatuses(run.ID, map[string]string{
		"ensure_processor": "SUCCEEDED", "generate_ticks": "SUCCEEDED", "wait_for_catchup": "FAILED",
		"quality_check": "SKIPPED", "publish_summary": "SKIPPED", "ai_investigation": "SUCCEEDED", "notify": "SUCCEEDED",
	})
	if a := h.approvals(run.ID); len(a) != 1 || a[0].ActionType != "manual_check" || a[0].Status != "PENDING" {
		t.Errorf("approvals %+v; want one PENDING manual_check", a)
	}
	wait := h.Task(run.ID, "wait_for_catchup")
	attempts := h.Attempts(wait.ID)
	if len(attempts) != 2 {
		t.Errorf("wait_for_catchup made %d attempts; want 2 (its max_attempts)", len(attempts))
	}
	for _, a := range attempts {
		if a.ErrorCode == nil || *a.ErrorCode != marketdata.CodeNotCaughtUp {
			t.Errorf("wait_for_catchup attempt %d error %v; want %s", a.AttemptNumber, a.ErrorCode, marketdata.CodeNotCaughtUp)
		}
	}
	assertPublished(h, k, run.ID, false)
}
