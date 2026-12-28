//go:build e2e && chaos

package e2e

// Support for the system chaos suite (task 09.04, test/chaos): a steady workload, the
// invariant checks (test/chaos/invariants) over the harness's database, a scheduler-leader
// sampler for I7, failure artifacts, and process exit codes for the SIGTERM tests.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/daishakpatel/flowforge/internal/testutil"
	"github.com/daishakpatel/flowforge/test/chaos"
	"github.com/daishakpatel/flowforge/test/chaos/invariants"
)

// chaosRunTimeout bounds how long the runs of a scenario may take to finish after the heal.
const chaosRunTimeout = 3 * time.Minute

// workload posts runs of one workflow at a steady pace until halted. A refused or failed request
// (the API is down, Postgres is paused) is counted, not fatal: the scenario judges it.
type workload struct {
	h       *Harness
	wf      string
	mu      sync.Mutex
	ids     []string
	refused atomic.Int64
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

// startLoad starts one run of wf every every (input {"i": n}).
func (h *Harness) startLoad(wf string, every time.Duration) *workload {
	l := &workload{h: h, wf: wf, stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(l.done)
		t := time.NewTicker(every)
		defer t.Stop()
		for i := 0; ; i++ {
			l.post(i)
			select {
			case <-l.stop:
				return
			case <-t.C:
			}
		}
	}()
	h.t.Cleanup(func() { l.halt() })
	return l
}

func (l *workload) post(i int) {
	var r Run
	st, _, err := l.h.Do("POST", "/api/v1/workflows/"+l.wf+"/runs", map[string]any{"input": map[string]any{"i": i}}, &r)
	if err != nil || st != http.StatusCreated {
		l.refused.Add(1)
		return
	}
	l.mu.Lock()
	l.ids = append(l.ids, r.ID)
	l.mu.Unlock()
}

// halt stops posting and returns the ids of the runs started.
func (l *workload) halt() []string {
	l.once.Do(func() { close(l.stop) })
	<-l.done
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.ids)
}

func (l *workload) started() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.ids)
}

// runsSucceed waits until every run in ids is terminal and reports those that did not succeed.
func (h *Harness) runsSucceed(ids []string, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	var bad []string
	for _, id := range ids {
		var r Run
		for {
			st, _, err := h.Do("GET", "/api/v1/runs/"+id, nil, &r)
			if err == nil && st == http.StatusOK && slices.Contains(terminalRun, r.Status) {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("run %s is %q after %s; tasks:%s", id, r.Status, timeout, h.describe(id))
			}
			time.Sleep(200 * time.Millisecond) //nolint:forbidigo // bounded poll of a remote state
		}
		if r.Status != "SUCCEEDED" {
			bad = append(bad, id+"="+r.Status)
		}
	}
	if len(bad) > 0 {
		return fmt.Errorf("%d of %d runs did not succeed: %s", len(bad), len(ids), strings.Join(bad, ", "))
	}
	return nil
}

// invariantsHold checks I1–I4 and I6 over the database (and the 03.04 invariants through
// AssertHealthy), returning the violations as one error.
func (h *Harness) invariantsHold(o invariants.Options) error {
	h.t.Helper()
	h.AssertHealthy()
	snap, err := invariants.Load(context.WithoutCancel(h.t.Context()), h.DB)
	if err != nil {
		return err
	}
	return violations(invariants.Check(snap, o))
}

// published waits until every outbox row is published (I4's "eventually"), then checks I1–I6.
func (h *Harness) published(timeout time.Duration) error {
	if !testutil.Eventually(func() bool {
		return h.count(`SELECT count(*) FROM outbox WHERE published_at IS NULL`) == 0
	}, timeout, 250*time.Millisecond) {
		return fmt.Errorf("%d outbox rows still unpublished after %s",
			h.count(`SELECT count(*) FROM outbox WHERE published_at IS NULL`), timeout)
	}
	return h.invariantsHold(invariants.Options{RequirePublished: true})
}

func violations(vs []invariants.Violation) error {
	if len(vs) == 0 {
		return nil
	}
	msgs := make([]string, 0, len(vs))
	for i, v := range vs {
		if i == 10 {
			msgs = append(msgs, fmt.Sprintf("… and %d more", len(vs)-10))
			break
		}
		msgs = append(msgs, v.String())
	}
	return errors.New("invariants broken: " + strings.Join(msgs, "; "))
}

// leaderSampler reads the schedulers' flowforge_scheduler_is_leader every 200 ms (I7).
type leaderSampler struct {
	mu      sync.Mutex
	samples []invariants.Sample
	stop    chan struct{}
	done    chan struct{}
	once    sync.Once
}

func (h *Harness) sampleLeaders(scheds []*Proc) *leaderSampler {
	s := &leaderSampler{stop: make(chan struct{}), done: make(chan struct{})}
	go func() {
		defer close(s.done)
		for {
			if n := h.leaders(scheds); n >= 0 { // -1: a running scheduler did not answer (paused)
				s.mu.Lock()
				s.samples = append(s.samples, invariants.Sample{At: time.Now(), Leaders: n})
				s.mu.Unlock()
			}
			select {
			case <-s.stop:
				return
			case <-time.After(200 * time.Millisecond):
			}
		}
	}()
	h.t.Cleanup(func() { s.halt() })
	return s
}

func (s *leaderSampler) halt() []invariants.Sample {
	s.once.Do(func() { close(s.stop) })
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Clone(s.samples)
}

// unique checks I7 on the samples taken since settle.
func (s *leaderSampler) unique(tl *chaos.Timeline, settle time.Time) error {
	samples := s.halt()
	tl.Note("I7 checked on %d leader samples", len(samples))
	return violations(invariants.Leaders(samples, settle))
}

// artifacts keeps every process log and a JSON dump of the key tables in dir.
func (h *Harness) artifacts(dir string) {
	logs, _ := filepath.Glob(filepath.Join(h.logDir, "*.log"))
	for _, p := range logs {
		if raw, err := os.ReadFile(p); err == nil { //nolint:gosec // a log this harness wrote
			_ = os.WriteFile(filepath.Join(dir, filepath.Base(p)), raw, 0o600) //nolint:gosec // the artifact directory
		}
	}
	for _, table := range []string{"workflow_runs", "workflow_tasks", "task_attempts", "approval_requests", "outbox", "worker_observations"} {
		h.dumpTable(dir, table)
	}
}

func (h *Harness) dumpTable(dir, table string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := h.DB.Query(ctx, `SELECT row_to_json(t)::text FROM `+table+` t LIMIT 5000`) //nolint:gosec // fixed table names
	if err != nil {
		return
	}
	defer rows.Close()
	f, err := os.Create(filepath.Join(dir, table+".jsonl")) //nolint:gosec // the artifact directory
	if err != nil {
		return
	}
	defer func() { _ = f.Close() }()
	for rows.Next() {
		var line string
		if rows.Scan(&line) == nil {
			_, _ = io.WriteString(f, line+"\n")
		}
	}
}

// exitCode is p's exit status once it exited (-1 after a signal exit, or while it runs).
func (p *Proc) exitCode() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.cmd == nil || p.cmd.ProcessState == nil {
		return -1
	}
	return p.cmd.ProcessState.ExitCode()
}

// sigterm sends SIGTERM and returns how long p took to exit and its exit code; past limit it
// kills p and reports the overrun.
func (h *Harness) sigterm(p *Proc, limit time.Duration) (time.Duration, int, error) {
	start := time.Now()
	done, ok := p.signal(syscall.SIGTERM)
	if !ok {
		return 0, -1, fmt.Errorf("%s is not running", p.Name)
	}
	select {
	case <-done:
	case <-time.After(limit):
		h.Kill(p)
		return limit, -1, fmt.Errorf("%s still running %s after SIGTERM", p.Name, limit)
	}
	return time.Since(start), p.exitCode(), nil
}

// statusOf returns the HTTP status of GET url, with the admin key when auth (0: unreachable).
func (h *Harness) statusOf(url string, auth bool) int {
	req, err := http.NewRequestWithContext(h.t.Context(), http.MethodGet, url, nil)
	if err != nil {
		return 0
	}
	if auth {
		req.Header.Set("Authorization", "Bearer "+h.AdminKey)
	}
	resp, err := h.http.Do(req)
	if err != nil {
		return 0
	}
	_ = resp.Body.Close()
	return resp.StatusCode
}

// scenario adds what every scenario shares: this harness's artifacts.
func (h *Harness) scenario(s chaos.Scenario) chaos.Scenario {
	s.Artifacts = h.artifacts
	return s
}

// fault is a chaos.Fault from two actions that cannot fail (the harness fails the test itself).
func fault(name string, inject, heal func()) chaos.Fault {
	return chaos.Fault{Name: name,
		Inject: func() error { inject(); return nil },
		Heal:   func() error { heal(); return nil }}
}

// jsonOf renders v compactly for an error or a timeline note.
func jsonOf(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}

// httptestServer serves h on a loopback port until the test ends and returns its URL.
func httptestServer(t *testing.T, h http.Handler) string {
	t.Helper()
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	return srv.URL
}
