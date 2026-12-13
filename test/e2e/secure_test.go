//go:build e2e

package e2e

import (
	"context"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/config"
	"github.com/daishakpatel/flowforge/internal/devcerts"
	"github.com/daishakpatel/flowforge/internal/raftkv/client"
)

// TestSecure_FullLoopOverMutualTLS (09.01 §8, the secure profile): Raft (client and peer ports),
// the API (REST and the workers' gRPC), the schedulers, the workers and the real AI service all run
// with TLS, client certificates required on the internal listeners and the AI service. The 06.06
// loop still works end to end: a task fails, the AI service (mock mode) investigates over HTTPS
// and proposes retrying it, an operator approves, the run succeeds. Plaintext is refused.
func TestSecure_FullLoopOverMutualTLS(t *testing.T) {
	python := aiServicePython(t)
	dir := t.TempDir()
	now := time.Now()
	ca, err := devcerts.NewCA("flowforge-e2e-ca", now.Add(-time.Hour), now.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	caPath := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(caPath, ca.CertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	// One certificate for every process: they all listen on 127.0.0.1.
	cert, key, err := ca.IssueFiles(dir, "node", []string{"localhost", "127.0.0.1"}, now.Add(-time.Hour), now.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	tlsCfg := config.TLS{Cert: cert, Key: key, CA: caPath, ClientAuth: "require"}
	clientTLS, err := tlsCfg.ClientConfig()
	if err != nil {
		t.Fatal(err)
	}
	h := NewRaftTLS(t, map[string]string{
		"FF_TLS_CERT": cert, "FF_TLS_KEY": key, "FF_TLS_CA": caPath, "FF_TLS_CLIENT_AUTH": "require",
	}, clientTLS)
	h.StartAPI()
	h.startAIServiceTLS(python, cert, key, caPath)
	h.StartScheduler()
	w1 := h.StartWorker("worker-1", 1)

	r := h.StartRun(h.CreateWorkflow(fixture("ai-approval")), nil)
	h.WaitAttempt(r.ID, "work", 30*time.Second, running("worker-1"))
	h.Kill(w1) // the only attempt is lost: work FAILED, so investigate runs
	h.StartWorker("worker-2", 1)
	h.mustStatus("run", h.WaitRun(r.ID, runTimeout, terminalRun...).Status, "NEEDS_ATTENTION")
	h.mustTaskStatuses(r.ID, map[string]string{"work": "FAILED", "investigate": "SUCCEEDED", "publish": "SKIPPED"})
	pending := h.approvals(r.ID)
	if len(pending) != 1 || pending[0].ActionType != "retry_task" || pending[0].Status != "PENDING" {
		t.Fatalf("approvals %+v; want one PENDING retry_task from the AI service", pending)
	}
	var done approval
	h.MustDo("POST", "/api/v1/approvals/"+pending[0].ID+"/approve", map[string]any{"reason": "worker replaced"}, &done, http.StatusOK)
	if done.Status != "EXECUTED" {
		t.Fatalf("approval %+v; want EXECUTED", done)
	}
	h.mustStatus("run after approval", h.WaitRun(r.ID, runTimeout, "SUCCEEDED", "FAILED", "CANCELLED").Status, "SUCCEEDED")

	// Plaintext is refused: REST answers Go's own 400 to plain HTTP (never the handler's 401), and
	// a Raft client without TLS cannot read.
	plain := &http.Client{Timeout: 5 * time.Second}
	if resp, err := plain.Get("http://" + strings.TrimPrefix(h.APIURL, "https://") + "/api/v1/runs"); err == nil { //nolint:noctx // bounded by the client timeout
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("plain HTTP to the API: %d, want a TLS refusal (400)", resp.StatusCode)
		}
	}
	kv, err := client.New(client.Config{Endpoints: strings.Split(h.raftEndpoints, ",")})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = kv.Close() }()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := kv.Get(ctx, "anything"); err == nil {
		t.Error("a plaintext Raft client read the store")
	}
	h.AssertHealthy()
}

// startAIServiceTLS is startAIService with the AI service serving HTTPS, requiring the workers'
// client certificate, and calling FlowForge's API over HTTPS with the dev CA (AI_FLOWFORGE_CA).
func (h *Harness) startAIServiceTLS(python, cert, key, ca string) *Proc {
	h.t.Helper()
	addr := freeAddr(h.t)
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		h.t.Fatal(err)
	}
	h.aiToken = h.apiKey("e2e-ai", "ai-readonly")
	p := h.startCommand("ai-ops", python,
		[]string{"-m", "uvicorn", "--factory", "aiops.api.main:build", "--host", host, "--port", port,
			"--ssl-certfile", cert, "--ssl-keyfile", key, "--ssl-ca-certs", ca, "--ssl-cert-reqs", "2"}, addr,
		map[string]string{
			"AI_MODE": "mock", "AI_FLOWFORGE_URL": h.APIURL, "AI_FLOWFORGE_TOKEN": h.aiToken, "AI_FLOWFORGE_CA": ca,
			"FF_AI_SERVICE_KEY": aiServiceKey, "AI_LOG_LEVEL": "info",
		})
	if h.WorkerEnv == nil {
		h.WorkerEnv = map[string]string{}
	}
	h.WorkerEnv["FF_AI_URL"] = "https://" + addr
	h.WorkerEnv["FF_AI_TOKEN"] = aiServiceKey
	return p
}
