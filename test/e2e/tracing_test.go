//go:build e2e

package e2e

import (
	"context"
	"encoding/hex"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	coltracepb "go.opentelemetry.io/proto/otlp/collector/trace/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
)

// collector is an OTLP trace receiver in the test: the binaries export to it as they would to
// Jaeger or an OTel Collector (task 08.01 §8).
type collector struct {
	coltracepb.UnimplementedTraceServiceServer
	mu    sync.Mutex
	spans []gotSpan
}

type gotSpan struct {
	service, name, traceID string
	spanID                 string   // 08.03: the log audit matches log lines' span ids
	links                  []string // linked trace ids
	attrs                  map[string]string
}

func (c *collector) Export(_ context.Context, req *coltracepb.ExportTraceServiceRequest) (*coltracepb.ExportTraceServiceResponse, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, rs := range req.GetResourceSpans() {
		service := ""
		for _, a := range rs.GetResource().GetAttributes() {
			if a.GetKey() == "service.name" {
				service = a.GetValue().GetStringValue()
			}
		}
		for _, ss := range rs.GetScopeSpans() {
			for _, s := range ss.GetSpans() {
				g := gotSpan{service: service, name: s.GetName(), traceID: hex.EncodeToString(s.GetTraceId()),
					spanID: hex.EncodeToString(s.GetSpanId()), attrs: map[string]string{}}
				for _, l := range s.GetLinks() {
					g.links = append(g.links, hex.EncodeToString(l.GetTraceId()))
				}
				for _, a := range s.GetAttributes() {
					g.attrs[a.GetKey()] = a.GetValue().GetStringValue()
					if g.attrs[a.GetKey()] == "" {
						g.attrs[a.GetKey()] = a.GetValue().String() // a number or a bool
					}
				}
				c.spans = append(c.spans, g)
			}
		}
	}
	return &coltracepb.ExportTraceServiceResponse{}, nil
}

func (c *collector) all() []gotSpan {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]gotSpan(nil), c.spans...)
}

func startCollector(t *testing.T) (endpoint string, c *collector) {
	t.Helper()
	lis, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	c = &collector{}
	srv := grpc.NewServer()
	coltracepb.RegisterTraceServiceServer(srv, c)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return "http://" + lis.Addr().String(), c
}

// ServeHTTP is OTLP/HTTP with protobuf bodies, the protocol of the AI service's exporter (08.03).
func (c *collector) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(r.Body)
	req := &coltracepb.ExportTraceServiceRequest{}
	if err == nil {
		err = proto.Unmarshal(body, req)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	resp, _ := c.Export(r.Context(), req)
	out, _ := proto.Marshal(resp)
	w.Header().Set("Content-Type", "application/x-protobuf")
	_, _ = w.Write(out)
}

// httpEndpoint serves c over OTLP/HTTP too and returns the URL for OTEL_EXPORTER_OTLP_TRACES_ENDPOINT
// (the AI service; the Go exporters set their gRPC endpoint explicitly and ignore it).
func (c *collector) httpEndpoint(t *testing.T) string {
	t.Helper()
	srv := httptest.NewServer(c)
	t.Cleanup(srv.Close)
	return srv.URL + "/v1/traces"
}

// TestTracing_OneRunIsOneTrace (08.01 §8): the run's trace, stored at creation, holds the API's
// request span, the worker's attempts and the API's gRPC spans for their results, and the
// relay's Kafka publishes; the scheduler's pass links to it. No attribute carries a key.
func TestTracing_OneRunIsOneTrace(t *testing.T) {
	k := startKafka(t)
	endpoint, col := startCollector(t)
	h := New(t)
	h.Env = map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": endpoint}
	h.SchedulerEnv = map[string]string{"FF_EVENT_PUBLISHER": "kafka", "FF_KAFKA_BROKERS": strings.Join(k.Brokers, ",")}
	h.StartAll(1, 2)
	r := h.StartRun(h.CreateWorkflow(fixture("diamond")), nil)
	h.mustStatus("run", h.WaitRun(r.ID, runTimeout).Status, "SUCCEEDED")

	var tp string
	if err := h.DB.QueryRow(t.Context(), `SELECT trace_context FROM workflow_runs WHERE id = $1`, r.ID).Scan(&tp); err != nil {
		t.Fatal(err)
	}
	parts := strings.Split(tp, "-")
	if len(parts) != 4 {
		t.Fatalf("trace_context = %q, want a W3C traceparent", tp)
	}
	traceID := parts[1]

	want := map[string]string{ // span name → service, each wanted in the run's trace
		"worker.execute": "flowforge-worker",
		"kafka.publish":  "flowforge-scheduler",
	}
	deadline := time.Now().Add(30 * time.Second) // the exporters batch every 5 s
	for {
		missing := checkTrace(col.all(), traceID, r.ID, want)
		if len(missing) == 0 {
			break
		}
		if time.Now().After(deadline) {
			seen := map[string]int{}
			for _, s := range col.all() {
				where := "other trace"
				if s.traceID == traceID {
					where = "run trace"
				}
				seen[s.name+"@"+s.service+" ("+where+")"]++
			}
			t.Fatalf("trace %s is missing %v; exported: %v", traceID, missing, seen)
		}
		time.Sleep(500 * time.Millisecond)
	}

	secrets := []string{h.AdminKey, h.workerKey}
	for _, s := range col.all() {
		for key, v := range s.attrs {
			for _, secret := range secrets {
				if secret != "" && strings.Contains(v, secret) {
					t.Errorf("%s %s: attribute %s carries a key", s.service, s.name, key)
				}
			}
			if len(v) > 300 {
				t.Errorf("%s %s: attribute %s is %d bytes", s.service, s.name, key, len(v))
			}
		}
	}
	h.AssertHealthy()
}

// checkTrace returns what the run's trace still lacks.
func checkTrace(spans []gotSpan, traceID, runID string, want map[string]string) []string {
	have := map[string]bool{}
	for _, s := range spans {
		if s.traceID == traceID {
			have[s.name+"@"+s.service] = true
			if s.service == "flowforge-api" && strings.HasPrefix(s.name, "http./api/v1/") && s.attrs["http.request.method"] == "POST" {
				have["api.request"] = true
			}
			if s.service == "flowforge-api" && strings.Contains(s.name, "WorkerService/CompleteTask") {
				have["api.grpc"] = true
			}
			if s.name == "worker.execute" && s.attrs["run_id"] != runID {
				have["worker.execute.foreign"] = true
			}
		}
		if s.name == "scheduler.tick" && s.service == "flowforge-scheduler" {
			for _, l := range s.links {
				if l == traceID {
					have["scheduler.link"] = true
				}
			}
		}
	}
	var missing []string
	for name, service := range want {
		if !have[name+"@"+service] {
			missing = append(missing, name+"@"+service)
		}
	}
	for _, k := range []string{"api.request", "api.grpc", "scheduler.link"} {
		if !have[k] {
			missing = append(missing, k)
		}
	}
	if have["worker.execute.foreign"] {
		missing = append(missing, "worker.execute of another run in this trace")
	}
	return missing
}

// TestTracing_CollectorOutageIsHarmless (08.01 §8): with the collector unreachable a run still
// succeeds, and the spans that could not be delivered are counted.
func TestTracing_CollectorOutageIsHarmless(t *testing.T) {
	dead := freeAddr(t) // nothing listens there
	h := New(t)
	h.Env = map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": "http://" + dead}
	_, _, ws := h.StartAll(1, 2)
	r := h.StartRun(h.CreateWorkflow(fixture("diamond")), nil)
	h.mustStatus("run", h.WaitRun(r.ID, runTimeout).Status, "SUCCEEDED")
	deadline := time.Now().Add(30 * time.Second)
	for gauge(t, ws[0], "flowforge_otel_dropped_spans_total") == 0 {
		if time.Now().After(deadline) {
			t.Fatal("the worker's dropped-span counter stayed 0 with the collector down")
		}
		time.Sleep(500 * time.Millisecond)
	}
	h.AssertHealthy()
}

// TestTracing_Overhead (08.01 §8, opt-in: FF_E2E_TRACING_OVERHEAD=1) measures runs per second
// for FF_E2E_SOAK_RUNS (default 200) soak runs on 4 workers, exporting every span to a live
// collector, against the same with FF_OTEL_SAMPLER=0, and fails past a 10% regression.
func TestTracing_Overhead(t *testing.T) {
	if os.Getenv("FF_E2E_TRACING_OVERHEAD") != "1" {
		t.Skip("set FF_E2E_TRACING_OVERHEAD=1 to measure the tracing overhead")
	}
	runs := int(envInt("FF_E2E_SOAK_RUNS", 200))
	endpoint, _ := startCollector(t)
	measure := func(sampler string) float64 {
		h := New(t)
		h.Env = map[string]string{"OTEL_EXPORTER_OTLP_ENDPOINT": endpoint, "FF_OTEL_SAMPLER": sampler}
		h.StartAll(4, 4)
		wf := h.CreateWorkflow(fixture("soak"))
		start := time.Now()
		for i := range runs {
			h.StartRun(wf, map[string]any{"i": i})
		}
		for {
			var done int
			if err := h.DB.QueryRow(t.Context(), `SELECT count(*) FROM workflow_runs WHERE status = 'SUCCEEDED'`).Scan(&done); err != nil {
				t.Fatal(err)
			}
			if done == runs {
				break
			}
			if time.Since(start) > 10*time.Minute {
				t.Fatalf("sampler %s: %d of %d runs done after 10 min", sampler, done, runs)
			}
			time.Sleep(200 * time.Millisecond)
		}
		rate := float64(runs) / time.Since(start).Seconds()
		h.stopAll()
		return rate
	}
	off := measure("0")
	on := measure("1")
	loss := (off - on) / off
	t.Logf("TRACING OVERHEAD: %d soak runs; sampler 0: %.2f runs/s; sampler 1: %.2f runs/s; loss %.1f%%", runs, off, on, 100*loss)
	if loss > 0.10 {
		t.Errorf("tracing at 100%% sampling costs %.1f%% of the throughput, over the 10%% bar", 100*loss)
	}
}
